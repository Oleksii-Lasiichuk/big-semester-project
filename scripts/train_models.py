"""Models for the four prediction tasks and the feature-set ablation (Spark ML), compared with naive baselines.

Tasks (row = day d, known at 18:00 Kyiv; the target is the night that starts then)
  N1  national  next night is a massive attack (launched >= 300)             classification
  N2  national  next night's launched drones + missiles (model on log1p)     regression
  O1  oblast    next night (18:00-07:00) has >= 1 h of alert (raion share)   classification
  O2  oblast    next day's alert hours (raion share)                         regression
  O1L oblast    alerts 00:00-07:00 >= 1 h: the target of the midnight nowcast (D+24), compared with 18:00 sets

Split: train < 2025-04-01 <= validation < 2025-10-01 <= test <= TEST_END (last day with LLM coverage, so that
every feature set is evaluated on the same rows). Hyperparameters are chosen on validation, then the model is
refit on train + validation and scored once on test. National tasks tune on train < 2025-07-01 <= validation
< 2025-10-01 instead: there is no night with >= 300 launched before April 2025, so the standard train part has no
positive N1 examples.

Outputs: gold.model_comparison, gold.predictions_<task>, gold.reliability, gold.feature_sets, one MLflow run per
task x feature set x model, and the best set-B models for N1 and O1 registered in Unity Catalog (alias champion).

Usage: python scripts/train_models.py [--tasks N1,N2,O1,O2,O1L] [--no-register]
"""
import argparse
import json
import sys
import time
from pathlib import Path

_root = sys.argv[sys.argv.index("--root") + 1] if "--root" in sys.argv else str(Path(__file__).resolve().parents[1])
sys.path.insert(0, str(Path(_root) / "src"))
from pyspark.ml import Pipeline  # noqa: E402
from pyspark.ml.classification import GBTClassifier, LogisticRegression  # noqa: E402
from pyspark.ml.evaluation import BinaryClassificationEvaluator  # noqa: E402
from pyspark.ml.feature import SQLTransformer, StandardScaler, VectorAssembler  # noqa: E402
from pyspark.ml.functions import vector_to_array  # noqa: E402
from pyspark.ml.regression import GBTRegressor, LinearRegression  # noqa: E402
from pyspark.sql import Window  # noqa: E402
from pyspark.sql import functions as F  # noqa: E402
from pyspark.sql.types import BooleanType, NumericType  # noqa: E402

from pipeline import features as FS  # noqa: E402
from pipeline.io import ON_DATABRICKS, get_spark, materialize, read, table_name, write  # noqa: E402

VAL_START, TEST_START, TEST_END = "2025-04-01", "2025-10-01", "2026-11-18"
NAT_OK = "y_next_af_quality = 'ok'"
NAT_VAL_START = "2025-07-01"
TASKS = {
    "N1": dict(level="national", kind="clf", target="y_next_big_attack", filter=NAT_OK, today="launched",
               val_start=NAT_VAL_START,
               threshold=300, sets=FS.FORECAST_SETS + FS.NOWCAST_SETS),
    "N2": dict(level="national", kind="reg", target="y_next_launched", filter=NAT_OK, today="launched", log=True,
               val_start=NAT_VAL_START,
               sets=FS.FORECAST_SETS),
    "O1": dict(level="oblast", kind="clf", target="y_next_night_alert", today="night_alert_hours_share", threshold=1,
               sets=FS.FORECAST_SETS),
    "O2": dict(level="oblast", kind="reg", target="y_next_alert_hours_share", today="alert_hours_share",
               sets=FS.FORECAST_SETS),
    "O1L": dict(level="oblast", kind="clf", target="y_next_late_alert", today="late_alert_hours_share", threshold=1,
                sets=["B", "D", "D+"] + FS.NOWCAST_SETS),
}
GRIDS = {
    "lr": [{"regParam": r} for r in (0.01, 0.1, 1.0)],
    "gbt": [{"maxDepth": d} for d in (2, 4)],
}
CHAMPIONS = {"N1": "big_attack_n1", "O1": "night_alert_o1"}
MLFLOW_EXPERIMENT = "airwar_models"


# ------------------------------------------------------------------ data
def load(spark, cfg):
    tbl = "national_day" if cfg["level"] == "national" else "oblast_day"
    df = read(spark, "gold", tbl)
    numeric = {f.name for f in df.schema.fields if isinstance(f.dataType, (NumericType, BooleanType))}
    bad = FS.unassigned(df.columns, cfg["level"])
    if bad:
        raise SystemExit(f"gold.{tbl}: columns not classified as feature or non-feature: {bad}")
    return df.where(F.col("day") <= TEST_END), numeric


def keep_rows(df, cfg):
    df = df.where(F.col(cfg["target"]).isNotNull())
    return df.where(cfg["filter"]) if cfg.get("filter") else df


def add_baselines(df, cfg):
    """Persistence, 7-day mean (today and the 6 days before), climatology by month x weekday (x oblast).
    Window baselines are computed on the full calendar before rows are filtered; climatology from train rows."""
    part = ["oblast_id"] if cfg["level"] == "oblast" else []
    w = (Window.partitionBy(*part) if part else Window).orderBy("day")
    today = F.col(cfg["today"]).cast("double")
    if cfg["kind"] == "clf":
        today = (today >= cfg["threshold"]).cast("double")
    df = df.withColumn("b_today", today).withColumn("b_mean7", F.avg("b_today").over(w.rowsBetween(-6, 0)))
    y = F.col(cfg["target"]).cast("double")
    if cfg["level"] == "national" and cfg["kind"] == "clf":
        # rule: a massive attack is due when the last one was >= 7 nights ago (counting last night)
        last = F.max(F.when(F.col("launched") >= 300, F.col("day"))).over(w.rowsBetween(Window.unboundedPreceding, 0))
        df = df.withColumn("b_rule7", (F.datediff("day", last) >= 6).cast("double"))
    df = keep_rows(df, cfg)
    train = df.where(F.col("day") < TEST_START)  # climatology from everything before the test period
    keys = part + (["nn_month", "nn_weekday"] if cfg["level"] == "national" else ["nn_month"])
    clim = train.groupBy(*keys).agg(F.avg(y).alias("b_clim"))
    overall = train.select(F.avg(y)).first()[0]
    df = df.join(clim, keys, "left").withColumn("b_clim", F.coalesce("b_clim", F.lit(overall)))
    base = {"persistence": "b_today", "mean7": "b_mean7", "climatology": "b_clim"}
    if "b_rule7" in df.columns:
        base["rule_7d"] = "b_rule7"
    for c in base.values():  # persistence/mean7 are unknown in the alert gap: fall back to climatology
        df = df.withColumn(c, F.coalesce(F.col(c), F.col("b_clim")))
    return df, base


# ------------------------------------------------------------------ metrics
def clf_metrics(df, score, label):
    d = df.select(F.col(score).cast("double").alias("s"), F.col(label).cast("double").alias("y"))
    ev = BinaryClassificationEvaluator(rawPredictionCol="s", labelCol="y")
    p = F.least(F.greatest(F.col("s"), F.lit(1e-6)), F.lit(1 - 1e-6))
    r = d.agg(F.avg((F.col("s") - F.col("y")) ** 2).alias("brier"),
              F.avg(-(F.col("y") * F.log(p) + (1 - F.col("y")) * F.log(1 - p))).alias("logloss"),
              F.avg("y").alias("base_rate")).first()
    return {"roc_auc": ev.setMetricName("areaUnderROC").evaluate(d), "pr_auc": ev.setMetricName("areaUnderPR").evaluate(d),
            "brier": r["brier"], "logloss": r["logloss"], "base_rate": r["base_rate"]}


def reg_metrics(df, pred, label):
    r = df.agg(F.avg(F.abs(F.col(pred) - F.col(label))).alias("mae"),
               F.sqrt(F.avg((F.col(pred) - F.col(label)) ** 2)).alias("rmse")).first()
    return {"mae": r["mae"], "rmse": r["rmse"]}


def score_metric(cfg):
    return ("roc_auc", True) if cfg["kind"] == "clf" else ("mae", False)


# ------------------------------------------------------------------ models
def medians(train, cols):
    med = train.select([F.percentile_approx(c, 0.5).alias(c) for c in cols]).first().asDict()
    return {c: float(v) if v is not None else 0.0 for c, v in med.items()}


def build(kind, model, cols, params, label, med):
    """The pipeline starts with the missing-value step, so a saved model scores raw gold rows:
    median imputation (train medians) for the linear model, -1 for trees."""
    if model == "lr":
        fill = ", ".join(f"coalesce(cast({c} as double), {med[c]!r}) as m__{c}" for c in cols)
        stages = [SQLTransformer(statement=f"SELECT *, {fill} FROM __THIS__"),
                  VectorAssembler(inputCols=[f"m__{c}" for c in cols], outputCol="raw", handleInvalid="keep"),
                  StandardScaler(inputCol="raw", outputCol="features", withMean=True, withStd=True)]
        est = (LogisticRegression(labelCol=label, elasticNetParam=0.0, maxIter=200, **params) if kind == "clf"
               else LinearRegression(labelCol=label, elasticNetParam=0.0, maxIter=200, loss="huber", **params))
    else:
        fill = ", ".join(f"coalesce(cast({c} as double), -1.0) as t__{c}" for c in cols)
        stages = [SQLTransformer(statement=f"SELECT *, {fill} FROM __THIS__"),
                  VectorAssembler(inputCols=[f"t__{c}" for c in cols], outputCol="features", handleInvalid="keep")]
        common = dict(labelCol=label, maxIter=120, stepSize=0.05, subsamplingRate=0.8, featureSubsetStrategy="sqrt",
                      minInstancesPerNode=20, seed=42, **params)
        est = GBTClassifier(**common) if kind == "clf" else GBTRegressor(lossType="absolute", **common)
    return Pipeline(stages=stages + [est])


def predict(model, df, cfg, out):
    p = model.transform(df)
    if cfg["kind"] == "clf":
        return p.withColumn(out, vector_to_array("probability")[1])
    v = F.col("prediction")
    if cfg.get("log"):
        v = F.expm1(v)
    return p.withColumn(out, F.greatest(F.lit(0.0), v))


def importances(model, cols, kind_model):
    m = model.stages[-1]
    vals = m.featureImportances.toArray() if kind_model == "gbt" else [abs(x) for x in m.coefficients.toArray()]
    return sorted(zip(cols, map(float, vals)), key=lambda x: -x[1])[:15]


# ------------------------------------------------------------------ main loop
def run_task(spark, name, cfg, mlflow, register):
    t0 = time.time()
    df, numeric = load(spark, cfg)
    label = "label"
    y = F.col(cfg["target"]).cast("double")
    df = df.withColumn(label, F.log1p(y) if cfg.get("log") else y)
    df, base = add_baselines(df, cfg)
    key = ["day"] + (["oblast_id"] if cfg["level"] == "oblast" else [])
    all_cols = sorted({c for s in cfg["sets"] for c in FS.feature_columns(df.columns, cfg["level"], s, numeric)})
    df = df.select(*key, cfg["target"], label, *base.values(),
                   *[F.col(c).cast("double").alias(c) for c in all_cols])
    df = materialize(df, f"train_{name.lower()}")
    vs = cfg.get("val_start", VAL_START)
    tr, va = df.where(F.col("day") < vs), df.where((F.col("day") >= vs) & (F.col("day") < TEST_START))
    trva, te = df.where(F.col("day") < TEST_START), df.where(F.col("day") >= TEST_START)
    n_train, n_test = trva.count(), te.count()
    rows, imp_rows, champion = [], [], None
    metric, higher = score_metric(cfg)
    metrics_fn = (lambda d, c: clf_metrics(d, c, cfg["target"])) if cfg["kind"] == "clf" else \
                 (lambda d, c: reg_metrics(d, c, cfg["target"]))
    horizon = lambda s: "nowcast_24" if s in FS.NOWCAST_SETS else "forecast_18"  # noqa: E731

    for bname, bcol in base.items():
        for k, v in metrics_fn(te, bcol).items():
            rows.append((name, "forecast_18", "baseline", bname, k, float(v), n_train, n_test, 0, ""))
    print(f"\n== {name} ({cfg['target']}) train+val {n_train}, test {n_test} [{TEST_START} .. {TEST_END}]", flush=True)
    for r in rows:
        if r[4] == metric:
            print(f"  baseline {r[3]:12s} {metric} {r[5]:.4f}")

    test_scored = te.select(*key, cfg["target"], *base.values())
    for s in cfg["sets"]:
        cols = FS.feature_columns(all_cols, cfg["level"], s)
        med_tr, med = medians(tr, cols), medians(trva, cols)
        for mname, grid in GRIDS.items():
            best = None
            for params in grid:
                m = build(cfg["kind"], mname, cols, params, label, med_tr).fit(tr)
                v = metrics_fn(predict(m, va, cfg, "p"), "p")[metric]
                if best is None or (v > best[1] if higher else v < best[1]):
                    best = (params, v)
            model = build(cfg["kind"], mname, cols, best[0], label, med).fit(trva)
            col = f"p_{s.replace('+', 'plus')}_{mname}"
            pt = materialize(predict(model, te, cfg, col).select(*key, col), f"pred_{name.lower()}_{col.lower()}")
            test_scored = test_scored.join(pt, key, "left")
            res = metrics_fn(pt.join(te.select(*key, cfg["target"]), key), col)
            imp = importances(model, cols, mname)
            imp_rows += [(name, s, mname, i + 1, c, v) for i, (c, v) in enumerate(imp)]
            run_id = ""
            if mlflow:
                with mlflow.start_run(run_name=f"{name}_{s}_{mname}") as run:
                    run_id = run.info.run_id
                    mlflow.set_tags({"task": name, "feature_set": s, "model": mname, "horizon": horizon(s)})
                    mlflow.log_params({"target": cfg["target"], "n_features": len(cols), "val_start": vs,
                                       "test_start": TEST_START, "test_end": TEST_END, "n_train": n_train,
                                       "n_test": n_test, **{f"best_{k}": v for k, v in best[0].items()}})
                    mlflow.log_metrics({f"test_{k}": float(v) for k, v in res.items()} | {f"val_{metric}": best[1]})
                    mlflow.log_dict({c: v for c, v in imp}, "top_features.json")
                    mlflow.log_dict({"columns": cols}, "feature_columns.json")
            for k, v in res.items():
                rows.append((name, horizon(s), s, mname, k, float(v), n_train, n_test, len(cols), run_id))
            print(f"  {s:5s} {mname:4s} n_feat {len(cols):3d} val {metric} {best[1]:.4f} test {metric} {res[metric]:.4f} "
                  f"{best[0]} | top: {', '.join(c for c, _ in imp[:5])}", flush=True)
            if s == "B" and name in CHAMPIONS and (champion is None or (best[1] > champion["val"])):
                champion = dict(model=model, cols=cols, med=med, mname=mname, val=best[1], run_id=run_id, test=res)

    cols_out = ["task", "horizon", "feature_set", "model", "metric", "value", "n_train", "n_test", "n_features", "run_id"]
    comp = spark.createDataFrame(rows, cols_out).withColumn("test_start", F.lit(TEST_START)) \
                                                .withColumn("test_end", F.lit(TEST_END))
    write(test_scored.withColumnRenamed(cfg["target"], "actual"), "gold", f"predictions_{name.lower()}")
    imps = spark.createDataFrame(imp_rows, "task string, feature_set string, model string, rank int, feature string, "
                                           "importance double")
    rel = None
    if cfg["kind"] == "clf":
        rel = reliability(test_scored, cfg, name)
    if champion and register and mlflow:
        register_champion(spark, mlflow, name, champion, trva)
    print(f"  ({time.time() - t0:.0f}s)", flush=True)
    return comp, rel, imps


def reliability(scored, cfg, name):
    pcols = [c for c in scored.columns if c.startswith("p_")]
    out = None
    for c in pcols:
        r = (scored.where(F.col(c).isNotNull())
             .withColumn("bin", F.least(F.floor(F.col(c) * 10), F.lit(9)))
             .groupBy("bin").agg(F.avg(c).alias("mean_p"), F.avg(F.col(cfg["target"]).cast("double")).alias("observed"),
                                 F.count("*").alias("n"))
             .withColumn("task", F.lit(name)).withColumn("score", F.lit(c)))
        out = r if out is None else out.unionByName(r)
    return out


def register_champion(spark, mlflow, task, ch, trva):
    """Log the best set-B pipeline (with its imputation values) and register it in UC with alias champion."""
    from mlflow.models import infer_signature
    from pipeline.io import CATALOG, SCHEMA_PREFIX
    name = f"{CATALOG}.{SCHEMA_PREFIX}_gold.{CHAMPIONS[task]}"
    cols = ch["cols"]
    sample_in = trva.select(*cols).limit(20)
    sample_out = ch["model"].transform(sample_in).select(vector_to_array("probability")[1].alias("p")).toPandas()
    sig = infer_signature(sample_in.toPandas(), sample_out)
    with mlflow.start_run(run_name=f"{task}_B_{ch['mname']}_champion") as run:
        mlflow.set_tags({"task": task, "feature_set": "B", "model": ch["mname"], "champion": "true"})
        mlflow.log_dict({"columns": cols, "model": ch["mname"]}, "feature_spec.json")
        mlflow.log_metrics({f"test_{k}": float(v) for k, v in ch["test"].items()})
        vol = f"/Volumes/{CATALOG}/{SCHEMA_PREFIX}_bronze/raw/mlflow_tmp"
        info = mlflow.spark.log_model(ch["model"], artifact_path="model", signature=sig, dfs_tmpdir=vol,
                                      registered_model_name=name)
    from mlflow import MlflowClient
    c = MlflowClient()
    v = info.registered_model_version
    c.set_registered_model_alias(name, "champion", v)
    c.set_model_version_tag(name, v, "feature_spec_run", run.info.run_id)
    print(f"  registered {name} v{v} as champion ({ch['mname']}, val {ch['val']:.4f})", flush=True)


PARTS = ["model_comparison", "reliability", "model_top_features"]


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--tasks", default="N1,N2,O1,O2,O1L")
    ap.add_argument("--collect", action="store_true", help="only union the per-task tables into the combined ones")
    ap.add_argument("--no-register", action="store_true")
    ap.add_argument("--root")
    a = ap.parse_args()
    spark = get_spark()
    tasks = a.tasks.split(",")
    if not a.collect:
        mlflow = None
        if ON_DATABRICKS:
            import mlflow
            mlflow.autolog(disable=True)  # Spark ML autologging fails on serverless
            mlflow.set_registry_uri("databricks-uc")
            user = spark.sql("select current_user()").first()[0]
            mlflow.set_experiment(f"/Users/{user}/{MLFLOW_EXPERIMENT}")
        for t in tasks:
            # per-task tables, so tasks can run as parallel job tasks; --collect unions them
            for tbl, part in zip(PARTS, run_task(spark, t, TASKS[t], mlflow, not a.no_register)):
                if part is not None:
                    write(part, "gold", f"{tbl}_{t.lower()}")
    for tbl in PARTS:
        parts = [read(spark, "gold", f"{tbl}_{t.lower()}") for t in TASKS if _exists(spark, f"{tbl}_{t.lower()}")]
        if parts:
            out = parts[0]
            for x in parts[1:]:
                out = out.unionByName(x)
            write(out, "gold", tbl)
    fs = [(lvl, s, c) for lvl in ("national", "oblast") for s in FS.SETS
          for c in FS.feature_columns(read(spark, "gold", "national_day" if lvl == "national" else "oblast_day").columns, lvl, s)]
    write(spark.createDataFrame(fs, "level string, feature_set string, column string"), "gold", "feature_sets")


def _exists(spark, name):
    try:
        read(spark, "gold", name).limit(1).count()
        return True
    except Exception:
        return False


if __name__ == "__main__":
    main()
