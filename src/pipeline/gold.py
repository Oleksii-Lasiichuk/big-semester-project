"""Gold: model-ready feature tables.

oblast_day   one row per (day, oblast) for oblasts with alert data
national_day one row per day

Leakage rule: anything derived from events (alerts, launches, strikes, casualties, news) enters only as a value from
previous days (lag >= 1). Weather, moon, weekday and holidays enter for the same day, because they are known or
forecast in advance. Targets are given both for the same day and for the next day (y_next_*).
Day = report_day (18:00-18:00 Kyiv), named after the morning it ends in.

Exceptions, all known at 18:00 of day d:
- alerts and Air Force counts of day d itself (report-day aligned: the window ends at 18:00 d / the night ended that morning);
- nn_* columns: weather, moon, darkness, weekday and holidays of the NEXT night (the one being predicted);
  calendar values are exact, weather is a forecast in live use and reanalysis in training;
- tgw_* columns: Telegram warning posts published 12:00-18:00 Kyiv time on day d (feature set D+).
Nowcast-only columns (known at 24:00 d, used only by the separately labelled midnight nowcast):
- tgw24_*: warning posts 18:00-24:00 Kyiv time on day d; now24_*: alerts 18:00-24:00 on day d.
Alert data has a gap in the source (ALERT_GAPS): those report days are null, not zero.
"""
import re

from pyspark.sql import Window
from pyspark.sql import functions as F

KYIV = "Europe/Kyiv"

EXCLUDED_OBLASTS = ["UA44", "UA43", "UA85"]  # Luhansk, Crimea, Sevastopol: permanent alerts not in the data
import os

START = "2022-03-15"
# last report day with alert data; the live run sets PIPELINE_END_ALERTS to today (a partial day)
END_ALERTS = os.environ.get("PIPELINE_END_ALERTS", "2026-12-07")
ALERT_GAPS = [("2026-09-07", "2026-11-01")]  # source CSV has no alerts 2026-09-07 05:39 UTC -> 2026-11-01 17:20 UTC
WARN_CHANNELS = ["ssternenko", "lachentyt"]
WARN_RE = r"(?iU)(масован|ту-?95|стратегічн\w*\s+авіац|будьте обережн)"
NN_CALENDAR = ["moon_phase_day", "moon_illumination", "darkness_hours", "weekday", "iso_week", "month", "holiday_ua",
               "holiday_ru"]
WEATHER = ["cloud_cover_mean", "cloud_low_mean", "precip_mm", "snowfall_cm", "wind_mean_kmh", "gust_max_kmh",
           "temp_mean_c", "humidity_mean"]


def in_alert_gap(day_col="day"):
    cond = F.lit(False)
    for a, b in ALERT_GAPS:
        cond = cond | F.col(day_col).between(F.lit(a).cast("date"), F.lit(b).cast("date"))
    return cond


def _null_in_gap(df, cols):
    for c in cols:
        df = df.withColumn(c, F.when(in_alert_gap(), F.lit(None)).otherwise(F.col(c)))
    return df


def _next_night(df, cols, part=None):
    """nn_<col>: value of the next row (the night being predicted)."""
    w = (Window.partitionBy(*part) if part else Window).orderBy("day")
    for c in cols:
        df = df.withColumn(f"nn_{c}", F.lead(c, 1).over(w))
    return df


def tg_warnings(posts):
    """Warning posts per Kyiv calendar day on the warning channels.
    posted_utc is UTC; the Kyiv wall-clock time comes from from_utc_timestamp (session time zone must be UTC)."""
    local = F.from_utc_timestamp("posted_utc", KYIV)
    p = (posts.where(F.col("channel").isin(WARN_CHANNELS))
         .withColumn("day", F.to_date(local)).withColumn("h", F.hour(local))
         .withColumn("warn", F.coalesce(F.col("text"), F.lit("")).rlike(WARN_RE)))
    n = lambda cond, name: F.sum(F.when(cond, 1).otherwise(0)).alias(name)  # noqa: E731
    w1218, w1824 = F.col("h").between(12, 17), F.col("h").between(18, 23)
    return p.groupBy("day").agg(
        n(w1218 & F.col("warn"), "tgw_warn_posts"), n(w1218, "tgw_all_posts"),
        n(w1218 & F.col("warn") & (F.col("channel") == "ssternenko"), "tgw_warn_sternenko"),
        n(w1824 & F.col("warn"), "tgw24_warn_posts"), n(w1824, "tgw24_all_posts"),
        n(w1824 & F.col("warn") & (F.col("channel") == "ssternenko"), "tgw24_warn_sternenko"))


def _add_warnings(df, s):
    tw = tg_warnings(s["tg_posts"])
    cols = [c for c in tw.columns if c != "day"]
    df = df.join(tw, "day", "left").fillna(0, subset=cols)
    df = df.withColumn("tgw_warn_flag", (F.col("tgw_warn_posts") > 0).cast("int")) \
           .withColumn("tgw24_warn_flag", ((F.col("tgw_warn_posts") + F.col("tgw24_warn_posts")) > 0).cast("int"))
    # posts are only known up to the end of the export
    last = s["tg_posts"].agg(F.max(F.to_date(F.from_utc_timestamp("posted_utc", KYIV)))).first()[0]
    for c in cols + ["tgw_warn_flag", "tgw24_warn_flag"]:
        df = df.withColumn(c, F.when(F.col("day") <= F.lit(last), F.col(c)))
    return df


def _lags(df, part, cols, lags=(1, 2, 7), means=(7, 28)):
    w = Window.partitionBy(*part).orderBy("day") if part else Window.orderBy("day")
    for c in cols:
        for k in lags:
            df = df.withColumn(f"{c}_lag{k}", F.lag(c, k).over(w))
        for k in means:
            df = df.withColumn(f"{c}_mean{k}", F.avg(c).over(w.rowsBetween(-k, -1)))
    return df


def _days_since(df, flag_col, out_col, part=None):
    """Days since the last day where flag_col is true (strictly before today)."""
    w = (Window.partitionBy(*part) if part else Window).orderBy("day").rowsBetween(Window.unboundedPreceding, -1)
    last = F.max(F.when(F.col(flag_col), F.col("day"))).over(w)
    return df.withColumn(out_col, F.datediff("day", last))


def _days_until(df, flag_col, out_col):
    w = Window.orderBy("day").rowsBetween(1, Window.unboundedFollowing)
    nxt = F.min(F.when(F.col(flag_col), F.col("day"))).over(w)
    return df.withColumn(out_col, F.datediff(nxt, "day"))


def national_day(spark, s):
    """s: dict of silver DataFrames."""
    days = spark.sql(f"select explode(sequence(to_date('2022-02-24'), date_add(current_date(), 1))) as day")

    af = s["af_nightly"].select(F.col("night").alias("day"), "launched", "shot_down", "hit_locations",
                                F.col("quality").alias("af_quality"))
    h = s["alerts_oblast_hourly"].where(~F.col("oblast_id").isin(EXCLUDED_OBLASTS)) \
        .withColumn("kh", F.hour(F.from_utc_timestamp("hour_utc", KYIV)))
    n_obl = 24
    alerts = (h.groupBy(F.col("report_day").alias("day"))
              .agg((F.sum("alert_minutes_share") / 60 / n_obl).alias("alert_hours_share_avg"),
                   (F.sum(F.when(F.col("kh").between(18, 23), F.col("alert_minutes_share"))) / 60 / n_obl)
                   .alias("evening_alert_hours_share_avg"),
                   F.sum("alert_starts").alias("alert_starts_total")))
    strikes = (s["strikes_on_russia"].groupBy(F.col("event_day").alias("day"))
               .agg(F.count("*").alias("ua_strike_events"),
                    F.sum(F.when(F.col("target_type") == "oil_refinery_or_depot", 1).otherwise(0)).alias("ua_strike_oil"),
                    F.sum(F.when(F.col("target_type") == "airfield", 1).otherwise(0)).alias("ua_strike_airfield"),
                    F.sum(F.when(F.col("confidence") == "high", 1).otherwise(0)).alias("ua_strike_high_conf")))
    cas = (s["casualty_daily"].groupBy(F.col("event_day").alias("day"))
           .agg(F.sum("killed").alias("civ_killed"), F.sum("injured").alias("civ_injured")))
    energy = (s["energy_events"].groupBy(F.col("event_day").alias("day"))
              .agg(F.sum("energy_strike_posts").alias("energy_strike_posts"), F.sum("outage_posts").alias("outage_posts")))
    dip = s["diplomacy_daily"].withColumnRenamed("event_day", "day")
    gd = s["gdelt_daily"].withColumnRenamed("event_date", "day")
    gd = gd.select("day", *[c for c in gd.columns if c.endswith(("_events", "_tone", "_goldstein"))])

    df = days
    for t in [af, alerts, strikes, cas, energy, dip, gd]:
        df = df.join(t, "day", "left")
    count_cols = [c for c in df.columns if c.endswith(("_events", "_posts", "_oil", "_airfield", "_high_conf"))
                  or c in ("civ_killed", "civ_injured", "peace_talks_positive", "peace_talks_negative",
                           "threat_or_ultimatum", "sanctions", "aid_to_ukraine", "mentions_trump", "mentions_putin",
                           "mentions_zelensky", "alert_starts_total")]
    gdelt_cols = set(gd.columns) - {"day"}  # a missing GDELT file is unknown, not zero
    df = df.fillna(0, subset=[c for c in count_cols if c not in gdelt_cols])
    df = df.fillna(0, subset=["alert_hours_share_avg", "evening_alert_hours_share_avg"])
    df = _null_in_gap(df, ["alert_hours_share_avg", "evening_alert_hours_share_avg", "alert_starts_total"])
    # after the last alert day the alert values are unknown, not zero
    for c in ["alert_hours_share_avg", "evening_alert_hours_share_avg", "alert_starts_total"]:
        df = df.withColumn(c, F.when(F.col("day") <= F.lit(END_ALERTS), F.col(c)))

    event_cols = [c for c in df.columns if c not in ("day", "af_quality", "evening_alert_hours_share_avg")]
    df = _lags(df, None, event_cols, lags=(1, 2, 3, 7), means=(3, 7, 28))

    # calendar: moon, darkness, weekday, holidays, diplomacy events
    df = df.join(s["dim_night"].withColumnRenamed("night", "day"), "day", "left").withColumn("month", F.month("day"))
    hol = s["holidays"].groupBy(F.col("date").alias("day")).agg(
        F.max(F.when(F.col("country").isin("UA", "both"), 1).otherwise(0)).alias("holiday_ua"),
        F.max(F.when(F.col("country").isin("RU", "both"), 1).otherwise(0)).alias("holiday_ru"))
    df = df.join(hol, "day", "left").fillna(0, subset=["holiday_ua", "holiday_ru"])
    df = df.withColumn("is_holiday", (F.col("holiday_ua") + F.col("holiday_ru")) > 0)
    df = _days_until(df, "is_holiday", "days_to_holiday")
    # announced events: a countdown is visible only from the announcement day (silver.diplomacy_calendar.announced)
    ev = s["diplomacy_calendar"].select(F.col("date").alias("ev"), "announced")
    vis = (days.crossJoin(ev).where((F.col("announced") <= F.col("day")) & (F.col("ev") >= F.col("day"))
                                                & (F.col("announced") < F.col("ev")))  # events known only once they happen: never
           .groupBy("day").agg(F.min(F.datediff("ev", "day")).alias("days_to_dip_event"),
                               F.max((F.col("ev") == F.col("day")) & (F.col("announced") < F.col("day"))).alias("dip_sched")))
    df = df.join(vis, "day", "left").fillna(False, subset=["dip_sched"])
    cal = s["diplomacy_calendar"].groupBy(F.col("date").alias("day")).agg(
        F.lit(True).alias("dip_event"),
        F.max(F.col("type").isin("summit", "talks", "call", "visit").cast("int")).alias("dip_talks"),
        F.max(F.col("type").isin("ultimatum", "sanctions").cast("int")).alias("dip_pressure"),
        F.max((F.col("type") == "military_milestone").cast("int")).alias("military_milestone"))
    df = df.join(cal, "day", "left").fillna(False, subset=["dip_event"]).fillna(0, subset=["dip_talks", "dip_pressure", "military_milestone"])
    df = _days_since(df, "dip_event", "days_since_dip_event")
    big = df.withColumn("big_attack", F.coalesce(F.col("launched") >= 300, F.lit(False)))
    df = _days_since(big, "big_attack", "days_since_big_attack")

    # next night: calendar and national mean weather (forecast in live use)
    wn = (s["weather_night"].where(~F.col("oblast_id").isin(EXCLUDED_OBLASTS))
          .groupBy(F.col("night").alias("day")).agg(*[F.round(F.avg(c), 2).alias(c) for c in WEATHER]))
    df = df.join(wn, "day", "left")
    df = _next_night(df, NN_CALENDAR + WEATHER)
    df = _add_warnings(df, s)

    w = Window.orderBy("day")
    df = (df.withColumn("y_next_launched", F.lead("launched", 1).over(w))
            .withColumn("y_next_af_quality", F.lead("af_quality", 1).over(w))
            .withColumn("y_next_big_attack", F.lead(F.col("launched") >= 300, 1).over(w).cast("int"))
            .withColumn("y_next_alert_hours_share_avg", F.lead("alert_hours_share_avg", 1).over(w))
            .withColumn("now24_evening_alert_hours_share_avg", F.lead("evening_alert_hours_share_avg", 1).over(w)))
    return df


def oblast_day(spark, s, nat):
    dims = s["dim_oblast"].where(~F.col("oblast_id").isin(EXCLUDED_OBLASTS)) \
                          .select("oblast_id", "lat", "lon", "frontline", F.col("occupation").alias("occupation"))
    days = spark.sql(f"select explode(sequence(to_date('{START}'), to_date('{END_ALERTS}'))) as day")
    grid = days.crossJoin(dims)

    h = (s["alerts_oblast_hourly"].withColumn("kh", F.hour(F.from_utc_timestamp("hour_utc", KYIV)))
         .withColumn("night_hour", (F.col("kh") >= 18) | (F.col("kh") < 7)))
    alerts = (h.groupBy(F.col("report_day").alias("day"), "oblast_id")
              .agg((F.sum("alert_minutes_share") / 60).alias("alert_hours_share"),
                   (F.sum("alert_minutes_any") / 60).alias("alert_hours_any"),
                   (F.sum(F.when(F.col("night_hour"), F.col("alert_minutes_share"))) / 60).alias("night_alert_hours_share"),
                   (F.sum(F.when(F.col("kh") < 7, F.col("alert_minutes_share"))) / 60).alias("late_alert_hours_share"),
                   (F.sum(F.when(F.col("kh") >= 18, F.col("alert_minutes_share"))) / 60).alias("evening_alert_hours_share"),
                   F.sum("alert_starts").alias("alert_starts")))
    cas = s["casualty_daily"].select(F.col("event_day").alias("day"), "oblast_id",
                                     F.col("killed").alias("obl_killed"), F.col("injured").alias("obl_injured"))
    en = s["energy_events"].where(F.col("oblast_id").isNotNull()).select(
        F.col("event_day").alias("day"), "oblast_id", F.col("energy_strike_posts").alias("obl_energy_strike_posts"),
        F.col("outage_posts").alias("obl_outage_posts"))
    att = (s["tg_events"].where(F.col("event_type") == "russian_attack_on_ukraine")
           .withColumn("oblast_id", F.explode("ua_oblast_ids"))
           .groupBy(F.col("event_day").alias("day"), "oblast_id").agg(F.count("*").alias("obl_attack_posts")))
    go = s["gdelt_oblast_daily"].select(F.col("event_date").alias("day"), "oblast_id",
                                        F.col("conflict_events").alias("obl_gdelt_conflict"), F.col("tone").alias("obl_gdelt_tone"))
    w = s["weather_night"].withColumnRenamed("night", "day").drop("n_hours")

    df = grid
    for t in [alerts, cas, en, att, go]:
        df = df.join(t, ["day", "oblast_id"], "left")
    obl_cols = ["alert_hours_share", "alert_hours_any", "night_alert_hours_share", "alert_starts", "obl_killed",
                "obl_injured", "obl_energy_strike_posts", "obl_outage_posts", "obl_attack_posts", "obl_gdelt_conflict"]
    alert_cols = ["alert_hours_share", "alert_hours_any", "night_alert_hours_share", "alert_starts",
                  "late_alert_hours_share", "evening_alert_hours_share"]
    df = df.fillna(0, subset=obl_cols + ["late_alert_hours_share", "evening_alert_hours_share"])
    df = _null_in_gap(df, alert_cols)
    df = _lags(df, ["oblast_id"], obl_cols, lags=(1, 2, 7), means=(7, 28))
    df = df.join(w, ["day", "oblast_id"], "left")
    df = _next_night(df, WEATHER, part=["oblast_id"])
    df = df.withColumn("occupation_level", F.when(F.col("occupation") == "partial", 1).otherwise(0))

    # national context: only lagged columns and same-day calendar columns
    keep = [c for c in nat.columns if re.search(r"_(lag|mean)\d+$", c)] + [
        "moon_phase_day", "moon_illumination", "darkness_hours", "weekday", "iso_week", "holiday_ua", "holiday_ru",
        "days_to_holiday", "dip_event", "dip_talks", "dip_pressure", "military_milestone", "days_since_dip_event",
        "days_to_dip_event", "dip_sched", "days_since_big_attack", "launched", "shot_down", "hit_locations",
        "alert_hours_share_avg", "alert_starts_total", "af_quality"]
    df = df.join(nat.select("day", *[F.col(c).alias(f"nat_{c}") for c in keep]), "day", "left")
    nn = [c for c in nat.columns if c.startswith("nn_") and c.replace("nn_", "") in NN_CALENDAR]
    tg = [c for c in nat.columns if c.startswith(("tgw_", "tgw24_"))]
    df = df.join(nat.select("day", *nn, *tg, "now24_evening_alert_hours_share_avg"), "day", "left")

    wo = Window.partitionBy("oblast_id").orderBy("day")
    df = (df.withColumn("y_next_alert_hours_share", F.lead("alert_hours_share", 1).over(wo))
            .withColumn("y_next_night_alert_hours_share", F.lead("night_alert_hours_share", 1).over(wo))
            .withColumn("y_next_late_alert_hours_share", F.lead("late_alert_hours_share", 1).over(wo))
            .withColumn("now24_evening_alert_hours_share", F.lead("evening_alert_hours_share", 1).over(wo)))
    return (df.withColumn("y_next_night_alert", (F.col("y_next_night_alert_hours_share") >= 1).cast("int"))
              .withColumn("y_next_late_alert", (F.col("y_next_late_alert_hours_share") >= 1).cast("int")))
