"""Streaming scorer (Databricks job airwar_stream): Auto Loader -> bronze stream tables -> features -> champion models.

Each run (serverless supports only trigger(availableNow=True)):
1. Auto Loader picks up new JSON files in /Volumes/<catalog>/airwar_bronze/stream/{alerts,weather,af} and appends them
   to airwar_bronze.stream_alerts / stream_weather / stream_af (checkpoints in the same volume).
2. Rebuild: alerts seen in the stream (pieces joined back into alerts, clipped at the stream clock) + silver history
   before the stream start; weather and Air Force rows from the stream override silver. The existing silver and gold
   functions build the feature rows, so training and serving share one feature code path.
3. Score the newest complete report day d (the night that starts at 18:00 d) with the set-B champions from Unity
   Catalog (models:/...night_alert_o1@champion, big_attack_n1@champion) and append to airwar_gold.predictions_live.

Usage (job parameter): --mode replay|live  [--reset] (drop stream tables and checkpoints first)
"""
import argparse
import sys
from datetime import datetime, timedelta, timezone
from pathlib import Path
from zoneinfo import ZoneInfo

_root = sys.argv[sys.argv.index("--root") + 1] if "--root" in sys.argv else str(Path(__file__).resolve().parents[1])
sys.path.insert(0, str(Path(_root) / "src"))
from pyspark.sql import functions as F  # noqa: E402
from pyspark.sql import types as T  # noqa: E402

from pipeline import features as FS  # noqa: E402
from pipeline import gold, silver  # noqa: E402
from pipeline.io import CATALOG, ON_DATABRICKS, SCHEMA_PREFIX, get_spark, materialize, read, table_name  # noqa: E402

KYIV = ZoneInfo("Europe/Kyiv")
STREAM = f"/Volumes/{CATALOG}/{SCHEMA_PREFIX}_bronze/stream"
MODELS = {"o1": f"{CATALOG}.{SCHEMA_PREFIX}_gold.night_alert_o1", "n1": f"{CATALOG}.{SCHEMA_PREFIX}_gold.big_attack_n1"}
HISTORY_DAYS = 40

S = T.StringType()
SCHEMAS = {
    "alerts": T.StructType([T.StructField(c, S) for c in
                            ["oblast", "raion", "hromada", "level", "alert_level", "orig_started_at", "started_at",
                             "finished_at"]] + [T.StructField("heartbeat", T.BooleanType())]),
    "weather": T.StructType([T.StructField("oblast_id", S), T.StructField("time_utc", S), T.StructField("source", S)]
                            + [T.StructField(v, T.DoubleType()) for v in
                               ["temperature_2m", "relative_humidity_2m", "precipitation", "snowfall", "cloud_cover",
                                "cloud_cover_low", "wind_speed_10m", "wind_gusts_10m", "wind_direction_10m"]]),
    "af": T.StructType([T.StructField("night", S), T.StructField("launched", T.DoubleType()),
                        T.StructField("shot_down", T.DoubleType()), T.StructField("hit_locations", T.DoubleType()),
                        T.StructField("quality", S), T.StructField("source", S)]),
}


def ingest(spark):
    """Auto Loader, availableNow: process whatever has landed, then stop."""
    for name, schema in SCHEMAS.items():
        q = (spark.readStream.format("cloudFiles").option("cloudFiles.format", "json")
             .option("cloudFiles.schemaLocation", f"{STREAM}/_schemas/{name}")
             .schema(schema).load(f"{STREAM}/{name}/")
             .withColumn("_ingested_at", F.current_timestamp())
             .withColumn("_source_file", F.col("_metadata.file_path"))
             .writeStream.option("checkpointLocation", f"{STREAM}/_checkpoints/{name}")
             .trigger(availableNow=True).toTable(table_name("bronze", f"stream_{name}")))
        q.awaitTermination()
        n = spark.table(table_name("bronze", f"stream_{name}")).count()
        print(f"stream_{name}: {n} rows in total", flush=True)


def reset(spark, w=None):
    for name in SCHEMAS:
        spark.sql(f"drop table if exists {table_name('bronze', f'stream_{name}')}")
    try:
        from databricks.sdk import WorkspaceClient
        w = w or WorkspaceClient()
        for sub in ["_checkpoints", "_schemas", "alerts", "weather", "af"]:
            _rm(w, f"{STREAM}/{sub}")
    except Exception as e:  # noqa: BLE001
        print(f"reset: {e!r}")


def _rm(w, path):
    try:
        for e in w.files.list_directory_contents(path):
            if e.is_directory:
                _rm(w, e.path)
            else:
                w.files.delete(e.path)
        w.files.delete_directory(path)
    except Exception:  # noqa: BLE001
        pass


def rebuild(spark, mode):
    """Silver inputs for gold, with the stream replacing what it covers. Returns (silver dict, score day, clock)."""
    sa = spark.table(table_name("bronze", "stream_alerts"))
    clock = sa.agg(F.max(F.to_timestamp("finished_at"))).first()[0]
    if clock is None:
        raise SystemExit("no alerts in the stream yet")
    clock = clock.replace(tzinfo=timezone.utc) if clock.tzinfo is None else clock
    real = sa.where(F.col("heartbeat").isNull() & F.col("orig_started_at").isNotNull())
    start = real.agg(F.min(F.to_timestamp("orig_started_at"))).first()[0] or clock
    # pieces -> alerts known so far
    stream_alerts = (real.groupBy("oblast", "raion", "hromada", "level", "alert_level", "orig_started_at")
                     .agg(F.max(F.to_timestamp("finished_at")).alias("f"))
                     .select("oblast", "raion", "hromada", "level", "alert_level",
                             F.date_format(F.to_timestamp("orig_started_at"), "yyyy-MM-dd HH:mm:ssXXX").alias("started_at"),
                             F.date_format("f", "yyyy-MM-dd HH:mm:ssXXX").alias("finished_at")))
    hist_from = (start - timedelta(days=HISTORY_DAYS)).strftime("%Y-%m-%d %H:%M:%S")
    st = start.strftime("%Y-%m-%d %H:%M:%S")
    b = read(spark, "bronze", "alerts")
    lvl = F.col("alert_level") if "alert_level" in b.columns else F.lit(None).cast("string")
    hist = (b.where((F.to_timestamp("started_at", "yyyy-MM-dd HH:mm:ssXXX") >= F.lit(hist_from).cast("timestamp"))
                    & (F.to_timestamp("started_at", "yyyy-MM-dd HH:mm:ssXXX") < F.lit(st).cast("timestamp")))
            .select("oblast", "raion", "hromada", "level", lvl.alias("alert_level"), "started_at", "finished_at"))
    if mode == "replay":  # history must not contain the future: clip alerts running at the stream start
        fin = F.to_timestamp("finished_at", "yyyy-MM-dd HH:mm:ssXXX")
        hist = hist.withColumn("finished_at", F.when(fin > F.lit(st).cast("timestamp"),
                                                     F.date_format(F.lit(st).cast("timestamp"), "yyyy-MM-dd HH:mm:ssXXX"))
                               .otherwise(F.col("finished_at")))
    bronze_like = hist.unionByName(stream_alerts)
    dim = read(spark, "silver", "dim_oblast")
    a, _ = silver.alerts(bronze_like, dim)
    red = silver.counted_alerts(a)
    rd = read(spark, "silver", "dim_raion")
    hourly = silver.alerts_oblast_hourly(silver.alerts_oblast_intervals(red), silver.alerts_raion_intervals(red, rd), rd)

    # score day: newest report day that has ended (replay) or today's partial day (live)
    now_kyiv = clock.astimezone(KYIV)
    if mode == "live":
        score_day = datetime.now(timezone.utc).astimezone(KYIV).date()
    else:
        score_day = now_kyiv.date() if now_kyiv.hour >= 18 else now_kyiv.date() - timedelta(days=1)

    names = ["af_nightly", "strikes_on_russia", "casualty_daily", "energy_events", "diplomacy_daily", "gdelt_daily",
             "gdelt_oblast_daily", "dim_night", "holidays", "diplomacy_calendar", "dim_oblast", "weather_night",
             "tg_events", "tg_posts"]
    s = {n: read(spark, "silver", n) for n in names}
    s["alerts_oblast_hourly"] = hourly.where(F.col("report_day") <= F.lit(score_day))

    # weather: stream rows override silver for the nights they cover
    sw = spark.table(table_name("bronze", "stream_weather")).dropDuplicates(["oblast_id", "time_utc"])
    if sw.limit(1).count():
        wn = silver.weather_night(sw)
        s["weather_night"] = (s["weather_night"].join(wn.select("oblast_id", "night"), ["oblast_id", "night"], "left_anti")
                              .unionByName(wn))
    # Air Force counts: stream rows override silver; in replay nothing after the score day is visible
    saf = spark.table(table_name("bronze", "stream_af"))
    af = s["af_nightly"]
    if saf.limit(1).count():
        new = (saf.select(F.to_date("night").alias("night"), "launched", "shot_down", "hit_locations", "quality")
               .groupBy("night").agg(F.max("launched").alias("launched"), F.max("shot_down").alias("shot_down"),
                                     F.max("hit_locations").alias("hit_locations"), F.first("quality").alias("quality")))
        keep = [c for c in af.columns]
        for c in keep:
            if c not in new.columns:
                new = new.withColumn(c, F.lit(None).cast(af.schema[c].dataType))
        af = af.join(new.select("night"), "night", "left_anti").unionByName(new.select(*keep))
    if mode == "replay":
        af = af.where(F.col("night") <= F.lit(score_day))
    s["af_nightly"] = af
    return s, score_day, clock


def load_champion(uri):
    import mlflow
    mlflow.set_registry_uri("databricks-uc")
    from mlflow import MlflowClient
    name = uri
    v = MlflowClient().get_model_version_by_alias(name, "champion")
    model = mlflow.spark.load_model(f"models:/{name}@champion",
                                    dfs_tmpdir=f"/Volumes/{CATALOG}/{SCHEMA_PREFIX}_bronze/raw/mlflow_tmp")
    return model, v.version


def score(spark, mode):
    s, day, clock = rebuild(spark, mode)
    gold.END_ALERTS = str(day)
    gold.START = str(day - timedelta(days=HISTORY_DAYS + 5))
    nat = materialize(gold.national_day(spark, s).where(F.col("day") >= F.lit(gold.START)), "stream_nat")
    obl = materialize(gold.oblast_day(spark, s, nat).where(F.col("day") == F.lit(day)), "stream_obl")
    nat_row = nat.where(F.col("day") == F.lit(day))

    out = obl.select("day", "oblast_id")
    versions = {}
    for key, uri in MODELS.items():
        try:
            model, ver = load_champion(uri)
        except Exception as e:  # noqa: BLE001
            print(f"model {uri}: {e!r}", flush=True)
            continue
        versions[key] = ver
        level = "oblast" if key == "o1" else "national"
        df = obl if level == "oblast" else nat_row
        cols = FS.feature_columns(df.columns, level, "B")
        p = model.transform(df.select("day", *(["oblast_id"] if level == "oblast" else []),
                                      *[F.col(c).cast("double").alias(c) for c in cols]))
        from pyspark.ml.functions import vector_to_array
        p = p.select("day", *(["oblast_id"] if level == "oblast" else []),
                     vector_to_array("probability")[1].alias("p_night_alert" if key == "o1" else "p_big_attack"))
        out = out.join(p, ["day", "oblast_id"] if level == "oblast" else ["day"], "left")
    feats = obl.select("oblast_id", "night_alert_hours_share", "alert_hours_share", "nn_cloud_cover_mean",
                       "nn_moon_illumination", "nat_launched")
    res = (out.join(feats, "oblast_id", "left")
           .join(read(spark, "silver", "dim_oblast").select("oblast_id", "name_en", "name_uk", "lat", "lon"), "oblast_id", "left")
           .withColumn("night_of", F.date_add("day", 1))
           .withColumn("mode", F.lit(mode))
           .withColumn("data_until", F.lit(clock.strftime("%Y-%m-%d %H:%M:%S")).cast("timestamp"))
           .withColumn("features_complete", F.lit(mode == "replay"))
           .withColumn("model_version_o1", F.lit(versions.get("o1")).cast("string"))
           .withColumn("model_version_n1", F.lit(versions.get("n1")).cast("string"))
           .withColumn("scored_at", F.current_timestamp()))
    res.write.mode("append").option("mergeSchema", "true").saveAsTable(table_name("gold", "predictions_live"))
    print(f"scored report day {day} (night of {day + timedelta(days=1)}), clock {clock:%Y-%m-%d %H:%M} UTC, "
          f"{res.count()} oblasts, models {versions}", flush=True)
    res.select("oblast_id", "name_en", "p_night_alert", "p_big_attack").orderBy(F.desc("p_night_alert")).show(30, False)


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--mode", default="replay")
    ap.add_argument("--reset", default="false")
    ap.add_argument("--root")
    a = ap.parse_args()
    spark = get_spark()
    if not ON_DATABRICKS:
        raise SystemExit("stream_score.py runs on Databricks (Auto Loader, Unity Catalog models)")
    spark.conf.set("spark.sql.session.timeZone", "UTC")
    if a.reset.lower() == "true":
        reset(spark)
        print("stream tables and checkpoints reset; land new files and run again")
        return
    ingest(spark)
    score(spark, a.mode)


if __name__ == "__main__":
    main()
