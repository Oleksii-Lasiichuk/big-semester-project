# Slides outline: predicting night air attacks on Ukraine

Presentation: 10 December 2026. About 12 slides, 10–12 minutes.
Numbers come from Databricks (`workspace.airwar_gold.*`, MLflow experiment `airwar_models`), final run of 2026-12-09
(job run 1031587773031250, with the verified diplomacy calendar).
Test period for every model: report days 2025-10-01 … 2026-11-18. A report day runs 18:00–18:00 Kyiv time and is
named after its morning. Prediction at 18:00 on day d is for the night that starts then.

---

## 1. Title

- "Can we see tonight's attack coming? A lakehouse of alerts, Air Force reports, weather, news and diplomacy"
- Team, course, date.
- Visual: map of Ukraine with tonight's alert probabilities (dashboard page *Tonight*).

## 2. Question and answer in one line

- Q1: Will an oblast get a night alert tonight? → **Yes, better than simple rules** (ROC-AUC 0.887 vs 0.874).
- Q2: Will tonight be a massive attack (≥ 300 drones and missiles)? → **Not at 18:00. At midnight, partly**
  (ROC-AUC 0.65–0.72 vs 0.54).
- Q3: Do the moon, cloud cover or diplomacy change attack size? → **No clear effect** against placebo dates.

## 3. Data

| Source | Rows | Period |
| --- | --- | --- |
| Air-raid alerts (Vadimkin dataset), red alerts only | 206,035 | 2022-03-15 … 2026-12-08 |
| Telegram posts (@kpszsu, @ssternenko, @lachentyt) | 201,650 | 2022-02-24 … 2026-12-08 |
| LLM-extracted events from those posts | 45,093 | … 2026-11-19 |
| Air Force nightly reports (launched / shot down) | 1,354 nights | … 2026-12-08 |
| Weather, ERA5 reanalysis, 27 oblast centres | 47,331 oblast-nights | … 2026-12-08 |
| GDELT news events | 15.6 M | … 2026-11-18 |
| Diplomatic calendar (hand-curated, sourced) | 42 events | 2022-02 … 2025-11 |

- Gold tables: `national_day` 1,750 days, `oblast_day` 41,496 oblast-days. 34 of 34 validation checks pass.
- Visual: dashboard page *Data*.

## 4. Architecture

- Medallion lakehouse in PySpark: bronze (raw) → silver (clean, deduplicated, Kyiv time) → gold (one row per
  day and per oblast-day, features + targets).
- Runs locally on Parquet and on Databricks as Delta tables (asset bundle, serverless jobs).
- Job `airwar_pipeline`: gold → 5 training tasks in parallel → collect results; effect checks.
- Job `airwar_stream`: Auto Loader → score with champion models → `gold.predictions_live`.
- MLflow tracking; champions in Unity Catalog (`night_alert_o1`, `big_attack_n1`, alias `champion`).
- Visual: the diagram from the README.

## 5. Time is the hard part

- Every timestamp is UTC in bronze and converted to Kyiv time (DST included). Spark result = pandas/zoneinfo on
  all 1,749 days (0 mismatches). Unit test covers the DST switch and window edges.
- Report day 18:00–18:00: row d may only use what is known at 18:00 on d.
- Fixes made for this:
  - weather/moon now describe *the predicted night* (`nn_*`), not the previous one;
  - the diplomacy countdown starts only when an event is **announced** (was a leak);
  - source gap 2026-09-07 … 2026-11-01 is null, not zero; yellow alerts (new from 2026-11-01) are not counted.

## 6. Tasks, feature sets, baselines

- Tasks: **O1** night alert per oblast (≥ 1 h, 18:00–07:00; 46% of oblast-nights), **O1L** late-night alert
  (00:00–07:00; 38%), **O2** alert hours per oblast, **N1** massive attack (≥ 300; 13% of nights), **N2** number launched.
- Feature sets, nested: A calendar + weather + moon; B + alert and Air Force history (what the stream can build);
  C + news, LLM events, GDELT; D + diplomacy and strikes on Russia; D+ + Telegram warning posts 12:00–18:00.
- Models: logistic / linear regression and gradient-boosted trees (Spark ML), tuned on validation
  (Apr–Sep 2025; national tasks Jul–Sep 2025), refit, scored once on test.
- Baselines: same as today, 7-day mean, climatology, and for N1 a rule "≥ 7 nights since the last massive attack".
- **Best model chosen by validation score, not test score.**

## 7. Result: night alert per oblast (O1, O2)

| Task | Model picked by validation | Test | Best baseline |
| --- | --- | --- | --- |
| O1 night alert, ROC-AUC | B, GBT | **0.887** (PR-AUC 0.901, Brier 0.128) | 7-day mean 0.874 (Brier 0.138) |
| O2 alert hours, MAE | B, linear | **1.51 h** (mean 4.46 h) | 7-day mean 1.63 h |

- More data does not help: C/D/D+ ≈ B (O1 0.875–0.893). News and diplomacy add nothing on top of alert history.
- Top features: 28-day mean of night alert hours, alert yesterday, longitude (east vs west), national launches.
- Visual: dashboard *Model* bar chart (ROC-AUC by set) + reliability curve.

## 8. Result: massive attacks (N1, N2)

| Task | Model picked by validation | Test | Best baseline |
| --- | --- | --- | --- |
| N1 ≥ 300 at 18:00, ROC-AUC | D+, GBT | 0.45 | rule 7 nights 0.54 |
| N2 launched, MAE | D, GBT | 124 | 7-day mean **97.6** (mean launched 187.5) |

- At 18:00 a massive attack is not predictable from these data. The best test score (D, linear, 0.60)
  looked weak on validation, so we do not claim it.
- N2: the validation pick loses to the 7-day mean. With the verified calendar, D looks best on validation (MAE 115)
  but is worse on test; no set beats the 7-day mean reliably (set B linear has test MAE 93.9 but was poor on validation).
- Honest message: attack size is a decision of the attacker, not a pattern in our inputs.

## 9. Forecast at 18:00 vs nowcast at midnight

| Task | 18:00 forecast (A–D, D+ = posts 12:00–18:00) | Midnight nowcast (B24, D+24 = posts 12:00–24:00 + evening alerts) |
| --- | --- | --- |
| O1L late-night alert 00:00–07:00, ROC-AUC | B GBT **0.865** (B LR 0.868, D+ 0.861) | B24 GBT **0.892**, D+24 0.872 |
| N1 massive attack (whole night), ROC-AUC | D+ GBT 0.45 (best on test D LR 0.60) | B24 GBT **0.653**, D+24 LR 0.719 (val pick B24) |
| Baselines | O1L 7-day mean 0.853; N1 rule 0.54 | same |

- For O1L the midnight target is only 00:00–07:00, so the evening is known and not predicted.
- N1 counts the whole night (Air Force report). It cannot be split at midnight, so the nowcast already sees
  part of the night it predicts. Treat the N1 nowcast as an upper bound, not a forecast.
- Telegram warning posts (D+ vs D, D+24 vs B24) add little; the gain at midnight comes from evening alerts.
- Visual: two columns, arrow from 18:00 to 24:00.

## 10. Effect checks against placebo dates

| Check | Observed | Placebo 90% range | p |
| --- | --- | --- | --- |
| Moon: big-attack rate, brightest minus darkest quarter | −0.010 | −0.048 … 0.044 | 0.57 |
| Cloud: big-attack rate, cloudiest minus clearest quarter | +0.024 | −0.046 … 0.014 | 0.04 |
| Diplomacy, all events (27): launched 7 nights after − before | +13.5 | −20.1 … 19.3 | 0.25 |
| Talks, summits, calls (14 events) | +26.2 | −27.8 … 27.5 | 0.11 |
| Ultimatums, sanctions (3 events) | −43.1 | −64.5 … 61.3 | 0.24 |

- Period 2024-07 … 2026-11 (840 nights) for moon/cloud; 2023-01 … 2026-11 for diplomacy. 2,000 placebos each.
- Diplomacy uses the verified calendar (every event has a source; aid pause moved to 2025-03-04 Kyiv time).
- Placebo for moon/cloud: the same series shifted 14–90 days (moon: whole lunar months excluded).
- Cloud is the only p < 0.05 out of five tests and the quarters are not monotone (Q3 highest) → not robust.
- Visual: dashboard table `effect_placebo` / bars with placebo band.

## 11. Streaming demo and dashboard

- Producer replays real alerts hour by hour (or polls the latest Vadimkin CSV + Open-Meteo forecast in live mode)
  into a Unity Catalog volume; Auto Loader ingests; the scorer rebuilds features and scores with the champions.
- Replay test: 72 hourly alert files + weather + Air Force for 2026-11-20 … 23 → night of 2026-11-23 scored for
  24 oblasts with `night_alert_o1` v1 and `big_attack_n1` v2 (east/front 0.91–0.97, west 0.17–0.22).
  After the final retrain the champions are `night_alert_o1` v2 and `big_attack_n1` v3 (set B, unchanged by the calendar).
- Live mode (run 2026-12-09 11:00 Kyiv): latest Vadimkin CSV (1,009 alerts in 3 days, newest 2026-12-08 11:11 UTC),
  Open-Meteo forecast (1,944 hourly rows), Air Force reports (129 and 76 launched on the last two nights)
  → tonight (night ending 2026-12-10): Kharkiv, Donetsk, Zaporizhzhia, Dnipro 0.94; Sumy 0.78, Chernihiv 0.78;
  west 0.26–0.29; massive attack 0.18. Flagged "features incomplete": the alert CSV lags about one day.
  On the day of the talk, compare with what happened that night.
- Dashboard: *Tonight* (map/bar per oblast, replay vs actual), *Model* (ablation, baselines, reliability,
  top features, effect checks), *Data* (sizes, validation).
- Demo: show the dashboard, run one producer burst + `airwar_stream`, refresh.

## 12. Limits and what we would do next

- Leakage audit (separate review): one real leak fixed (diplomacy countdown). Disclosed:
  casualty tolls include later updates (85 of 1,539 incidents grew after 18:00 the next day, about 9% more killed);
  LLM event dates can be backdated (0.5–3.7% of events).
- Weather is reanalysis (what happened), not a forecast; live mode uses the Open-Meteo forecast.
- LLM events end 2026-11-18 (no API key for later posts); test window ends there.
- Alert source gap 2026-09-07 … 2026-11-01; red/yellow alert levels only from 2026-11-01.
- Diplomatic calendar ends Nov 2025 and has 42 events; small samples for the effect checks.
- Next: forecast weather archives, more Telegram sources, per-oblast attack sizes, count models.
