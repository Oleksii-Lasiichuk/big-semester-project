"""Create or update the AI/BI (Lakeview) dashboard "Air attack lakehouse" with three pages: Tonight, Model, Data.

Run locally: python scripts/make_dashboard.py [--profile OWN] [--warehouse <id>]
The dashboard id is kept in data/dashboard_id.txt (ignored folder) so later runs update the same dashboard.
"""
import argparse
import json
from pathlib import Path

from databricks.sdk import WorkspaceClient
from databricks.sdk.service.dashboards import Dashboard

ROOT = Path(__file__).resolve().parents[1]
G, S = "workspace.airwar_gold", "workspace.airwar_silver"
ID_FILE = ROOT / "data" / "dashboard_id.txt"

DATASETS = {
    # ---------------- Tonight
    "live_oblast": f"""
WITH last AS (SELECT max(scored_at) AS t FROM {G}.predictions_live)
SELECT name_en AS oblast, round(p_night_alert, 3) AS p_night_alert, night_of, mode
FROM {G}.predictions_live p JOIN last ON p.scored_at = last.t""",
    "live_national": f"""
WITH last AS (SELECT max(scored_at) AS t FROM {G}.predictions_live)
SELECT first(night_of) AS night_of, first(mode) AS mode, round(first(p_big_attack), 3) AS p_big_attack,
       first(data_until) AS data_until, first(scored_at) AS scored_at,
       first(model_version_o1) AS model_o1, first(model_version_n1) AS model_n1,
       round(avg(p_night_alert), 3) AS mean_p_night_alert
FROM {G}.predictions_live p JOIN last ON p.scored_at = last.t""",
    "replay_nights": f"""
WITH lp AS (SELECT *, row_number() OVER (PARTITION BY day, oblast_id ORDER BY scored_at DESC) AS rn
            FROM {G}.predictions_live WHERE mode = 'replay'),
j AS (SELECT lp.night_of, lp.p_night_alert, o.y_next_night_alert AS actual
      FROM lp LEFT JOIN {G}.oblast_day o ON o.day = lp.day AND o.oblast_id = lp.oblast_id WHERE rn = 1)
SELECT night_of, 'predicted share of oblasts' AS series, avg(p_night_alert) AS value FROM j GROUP BY night_of
UNION ALL
SELECT night_of, 'actual share of oblasts', avg(actual) FROM j WHERE actual IS NOT NULL GROUP BY night_of""",
    "replay_outcomes": f"""
WITH lp AS (SELECT *, row_number() OVER (PARTITION BY day, oblast_id ORDER BY scored_at DESC) AS rn
            FROM {G}.predictions_live WHERE mode = 'replay')
SELECT lp.night_of, lp.name_en AS oblast, round(lp.p_night_alert, 3) AS p_night_alert,
       round(o.y_next_night_alert_hours_share, 1) AS actual_alert_hours,
       CASE WHEN o.y_next_night_alert IS NULL THEN 'pending'
            WHEN (lp.p_night_alert >= 0.5) = (o.y_next_night_alert = 1) THEN 'hit' ELSE 'miss' END AS outcome
FROM lp LEFT JOIN {G}.oblast_day o ON o.day = lp.day AND o.oblast_id = lp.oblast_id
WHERE rn = 1 ORDER BY lp.night_of DESC, p_night_alert DESC""",
    # ---------------- Model
    **{f"cmp_auc_{t.lower()}": f"""
SELECT feature_set, model, round(value, 3) AS roc_auc
FROM {G}.model_comparison WHERE metric = 'roc_auc' AND horizon = 'forecast_18' AND task = '{t}'""" for t in ("O1", "N1")},
    **{f"cmp_mae_{t.lower()}": f"""
SELECT feature_set, model, round(value, 3) AS mae
FROM {G}.model_comparison WHERE metric = 'mae' AND horizon = 'forecast_18' AND task = '{t}'""" for t in ("O2", "N2")},
    "cmp_table": f"""
SELECT task, horizon, feature_set, model,
       round(max(CASE WHEN metric = 'roc_auc' THEN value END), 3) AS roc_auc,
       round(max(CASE WHEN metric = 'pr_auc' THEN value END), 3) AS pr_auc,
       round(max(CASE WHEN metric = 'brier' THEN value END), 4) AS brier,
       round(max(CASE WHEN metric = 'mae' THEN value END), 3) AS mae,
       max(n_test) AS n_test
FROM {G}.model_comparison GROUP BY task, horizon, feature_set, model ORDER BY task, horizon, feature_set, model""",
    "o1_over_time": f"""
SELECT day, 'actual share of oblasts' AS series, avg(actual) AS value FROM {G}.predictions_o1 GROUP BY day
UNION ALL SELECT day, 'model B (GBT)', avg(p_B_gbt) FROM {G}.predictions_o1 GROUP BY day
UNION ALL SELECT day, 'persistence', avg(b_today) FROM {G}.predictions_o1 GROUP BY day""",
    "n2_over_time": f"""
SELECT day, 'actual' AS series, actual AS value FROM {G}.predictions_n2
UNION ALL SELECT day, 'model B (GBT)', p_B_gbt FROM {G}.predictions_n2
UNION ALL SELECT day, '7-day mean', b_mean7 FROM {G}.predictions_n2""",
    "reliability": f"""
SELECT task || ' ' || score AS model, round(mean_p, 3) AS mean_predicted, round(observed, 3) AS observed_rate, n
FROM {G}.reliability WHERE score IN ('p_B_gbt', 'p_B_lr') AND task IN ('O1', 'N1') ORDER BY model, mean_predicted""",
    "top_features": f"""
SELECT task, model, rank, feature, round(importance, 4) AS importance
FROM {G}.model_top_features WHERE feature_set = 'B' AND rank <= 10 ORDER BY task, model, rank""",
    "effects": f"""
SELECT check, statistic, round(observed, 3) AS observed, round(placebo_mean, 3) AS placebo_mean,
       round(placebo_p05, 3) AS placebo_p05, round(placebo_p95, 3) AS placebo_p95, round(p_value, 3) AS p_value, n,
       calendar_verified
FROM {G}.effect_placebo""",
    # ---------------- Data
    "validation": f"""SELECT table, check, passed, detail FROM {S}.validation_results ORDER BY passed, table""",
    "validation_summary": f"""
SELECT sum(CASE WHEN passed THEN 1 ELSE 0 END) AS passed, count(*) AS total FROM {S}.validation_results""",
    "table_stats": f"""
SELECT 'silver.alerts' AS table_name, count(*) AS rows, cast(min(started_utc) AS date) AS first_day, cast(max(started_utc) AS date) AS last_day FROM {S}.alerts
UNION ALL SELECT 'silver.tg_posts', count(*), cast(min(posted_utc) AS date), cast(max(posted_utc) AS date) FROM {S}.tg_posts
UNION ALL SELECT 'silver.tg_events (LLM)', count(*), min(event_day), max(event_day) FROM {S}.tg_events
UNION ALL SELECT 'silver.af_nightly', count(*), min(night), max(night) FROM {S}.af_nightly
UNION ALL SELECT 'silver.weather_night', count(*), min(night), max(night) FROM {S}.weather_night
UNION ALL SELECT 'silver.gdelt_events', count(*), min(event_date), max(event_date) FROM {S}.gdelt_events
UNION ALL SELECT 'silver.diplomacy_calendar', count(*), min(date), max(date) FROM {S}.diplomacy_calendar
UNION ALL SELECT 'gold.national_day', count(*), min(day), max(day) FROM {G}.national_day
UNION ALL SELECT 'gold.oblast_day', count(*), min(day), max(day) FROM {G}.oblast_day""",
}


def field(name):
    return {"name": name, "expression": f"`{name}`"}


def widget(name, ds, fields, spec, pos):
    return {"widget": {"name": name, "queries": [{"name": "main_query", "query": {
        "datasetName": ds, "fields": [field(f) for f in fields], "disaggregated": True}}], "spec": spec},
            "position": pos}


def text(name, lines, pos):
    # Lakeview joins the lines verbatim; add blank lines so markdown keeps the heading and paragraphs apart
    return {"widget": {"name": name, "multilineTextboxSpec": {"lines": [ln + "\n\n" for ln in lines]}}, "position": pos}


def frame(title):
    return {"showTitle": True, "title": title}


def bar(name, ds, x, y, title, pos, color=None, horizontal=False, group=True):
    enc = {"x": {"fieldName": x, "scale": {"type": "categorical"}}, "y": {"fieldName": y, "scale": {"type": "quantitative"}}}
    if horizontal:
        enc = {"x": {"fieldName": y, "scale": {"type": "quantitative"}},
               "y": {"fieldName": x, "scale": {"type": "categorical", "sort": {"by": "x-reversed"}}}}
    fields = [x, y]
    if color:
        enc["color"] = {"fieldName": color, "scale": {"type": "categorical"}}
        fields.append(color)
    spec = {"version": 3, "widgetType": "bar", "encodings": enc, "frame": frame(title)}
    if color and group:
        spec["mark"] = {"layout": "group"}
    return widget(name, ds, fields, spec, pos)


def line(name, ds, x, y, color, title, pos, xtype="temporal"):
    enc = {"x": {"fieldName": x, "scale": {"type": xtype}}, "y": {"fieldName": y, "scale": {"type": "quantitative"}},
           "color": {"fieldName": color, "scale": {"type": "categorical"}}}
    return widget(name, ds, [x, y, color], {"version": 3, "widgetType": "line", "encodings": enc, "frame": frame(title)}, pos)


def table(name, ds, cols, title, pos):
    spec = {"version": 2, "widgetType": "table",
            "encodings": {"columns": [{"fieldName": c, "displayName": c} for c in cols]}, "frame": frame(title)}
    return widget(name, ds, cols, spec, pos)


def counter(name, ds, col, title, pos):
    spec = {"version": 2, "widgetType": "counter", "encodings": {"value": {"fieldName": col}}, "frame": frame(title)}
    return widget(name, ds, [col], spec, pos)


def P(x, y, w, h):
    return {"x": x, "y": y, "width": w, "height": h}


def pages():
    tonight = [
        text("t_title", ["## Tonight: probability of a night alert (18:00-07:00, >= 1 h) per oblast",
                         "Fair model (feature set B: calendar, weather forecast, moon, own alert history, Air Force counts). "
                         "Scored by the airwar_stream job from files landed in the stream volume (replay or live)."], P(0, 0, 6, 2)),
        counter("c_big", "live_national", "p_big_attack", "National: P(massive attack, >= 300 launched)", P(0, 2, 2, 3)),
        counter("c_mean", "live_national", "mean_p_night_alert", "Mean P(night alert) over 24 oblasts", P(2, 2, 2, 3)),
        table("t_meta", "live_national", ["night_of", "mode", "data_until", "scored_at", "model_o1", "model_n1"],
              "Last scoring", P(4, 2, 2, 3)),
        bar("b_obl", "live_oblast", "oblast", "p_night_alert", "P(night alert) by oblast", P(0, 5, 3, 10), horizontal=True),
        bar("b_replay", "replay_nights", "night_of", "value", "Replay: predicted vs actual share of oblasts with a night alert",
            P(3, 5, 3, 5), color="series"),
        table("t_outcomes", "replay_outcomes", ["night_of", "oblast", "p_night_alert", "actual_alert_hours", "outcome"],
              "Replay: hits and misses (threshold 0.5)", P(3, 10, 3, 5)),
    ]
    model = [
        text("m_title", ["## Model: feature-set ablation vs baselines (test period from 2025-10-01)",
                         "A calendar + nature, B fair model (+ own history), C context (+ GDELT, diplomacy, strikes, energy, "
                         "casualties), D channel model (+ Telegram counts), D+ (+ warning posts 12:00-18:00). "
                         "Baselines: persistence, 7-day mean, climatology, rule (N1)."], P(0, 0, 6, 2)),
        bar("b_auc_o1", "cmp_auc_o1", "feature_set", "roc_auc", "ROC-AUC, O1 oblast night alert (higher is better)",
            P(0, 2, 3, 6), color="model"),
        bar("b_auc_n1", "cmp_auc_n1", "feature_set", "roc_auc", "ROC-AUC, N1 massive attack (higher is better)",
            P(3, 2, 3, 6), color="model"),
        bar("b_mae_o2", "cmp_mae_o2", "feature_set", "mae", "MAE, O2 next-day alert hours (lower is better)",
            P(0, 8, 3, 6), color="model"),
        bar("b_mae_n2", "cmp_mae_n2", "feature_set", "mae", "MAE, N2 launched drones + missiles (lower is better)",
            P(3, 8, 3, 6), color="model"),
        table("t_cmp", "cmp_table", ["task", "horizon", "feature_set", "model", "roc_auc", "pr_auc", "brier", "mae", "n_test"],
              "All results (forecast_18 = known at 18:00; nowcast_24 = midnight nowcast)", P(0, 14, 6, 8)),
        line("l_o1", "o1_over_time", "day", "value", "series", "O1 over the test period: share of oblasts with a night alert",
             P(0, 22, 3, 6)),
        line("l_n2", "n2_over_time", "day", "value", "series", "N2 over the test period: launched drones + missiles", P(3, 22, 3, 6)),
        line("l_rel", "reliability", "mean_predicted", "observed_rate", "model", "Reliability (set B): observed rate by predicted bin",
             P(0, 28, 3, 6), xtype="quantitative"),
        table("t_top", "top_features", ["task", "model", "rank", "feature", "importance"], "Top features, set B", P(3, 28, 3, 6)),
        table("t_eff", "effects", ["check", "statistic", "observed", "placebo_mean", "placebo_p05", "placebo_p95", "p_value", "n",
                                   "calendar_verified"], "Effect checks vs placebo dates", P(0, 34, 6, 5)),
    ]
    data = [
        text("d_title", ["## Data: sources, sizes, validation",
                         "Air-raid alerts (Vadimkin official dataset), Telegram (@kpszsu, @ssternenko, @lachentyt) with LLM "
                         "extraction (Claude Haiku batch), Air Force nightly counts, Open-Meteo weather, moon and calendars, "
                         "GDELT 1.0 events, diplomacy calendar. Medallion lakehouse: bronze -> silver -> gold (Delta, Unity Catalog)."],
             P(0, 0, 6, 2)),
        counter("c_pass", "validation_summary", "passed", "Validation checks passed", P(0, 2, 1, 3)),
        counter("c_total", "validation_summary", "total", "Validation checks total", P(1, 2, 1, 3)),
        table("t_stats", "table_stats", ["table_name", "rows", "first_day", "last_day"], "Tables", P(2, 2, 4, 6)),
        table("t_val", "validation", ["table", "check", "passed", "detail"], "Validation checks", P(0, 8, 6, 10)),
    ]
    return [{"name": "tonight", "displayName": "Tonight", "layout": tonight},
            {"name": "model", "displayName": "Model", "layout": model},
            {"name": "data", "displayName": "Data", "layout": data}]


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--profile", default="OWN")
    ap.add_argument("--warehouse")
    a = ap.parse_args()
    w = WorkspaceClient(profile=a.profile)
    wh = a.warehouse or next(iter(w.warehouses.list())).id
    ser = {"datasets": [{"name": k, "displayName": k, "queryLines": [q.strip()]} for k, q in DATASETS.items()],
           "pages": pages()}
    user = w.current_user.me().user_name
    d = Dashboard(display_name="Air attack lakehouse", warehouse_id=wh, serialized_dashboard=json.dumps(ser),
                  parent_path=f"/Users/{user}")
    did = ID_FILE.read_text().strip() if ID_FILE.exists() else None
    if did:
        d = w.lakeview.update(did, Dashboard(display_name=d.display_name, warehouse_id=wh, serialized_dashboard=d.serialized_dashboard))
    else:
        d = w.lakeview.create(d)
        ID_FILE.write_text(d.dashboard_id)
    w.lakeview.publish(d.dashboard_id, warehouse_id=wh, embed_credentials=True)
    print(f"dashboard {d.dashboard_id}: {w.config.host}/dashboardsv3/{d.dashboard_id}/published")


if __name__ == "__main__":
    main()
