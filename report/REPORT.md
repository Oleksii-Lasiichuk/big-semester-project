---
title: "Can we see tonight's attack coming?"
subtitle: "A lakehouse of air-raid alerts, Air Force reports, weather, news and diplomacy"
author: "Team BIG: Oleksii Lasiichuk, Pavlo Ruzhylo, Ivan Maksymchuk"
date: "Big Data Processing Technologies, Ukrainian Catholic University, 10 December 2026"
---

# 1. Executive summary

Every evening people in Ukraine ask the same question: will there be an alert tonight, and will it be a big attack? We wanted to know how much of the answer is already in the data at 18:00.

We collected seven sources for February 2022 to December 2026: 206,035 official air-raid alerts, 201,650 posts from three Telegram channels (the Air Force, @ssternenko and @lachentyt), 45,093 events extracted from those posts by an LLM, Air Force counts of drones and missiles for 1,354 nights, night weather for 27 oblast centres, 15.6 million GDELT news events (16 GB raw) and a hand-made calendar of 42 diplomatic events. A PySpark medallion lakehouse turns them into two tables: one row per night for the country (1,750 nights) and one row per oblast per night (41,496 rows). The same code runs on a laptop and on Databricks.

On top of these tables we trained Spark ML models for five tasks and compared each with simple rules: same as last night, the 7-day mean, the average for the same month and weekday, and for big attacks "due if the last one was 7 or more nights ago". Models were chosen on 2025 validation data and scored once on a test period they never saw, 1 October 2025 to 18 November 2026.

What we found:

- A night alert in an oblast can be predicted at 18:00: ROC-AUC 0.887 against 0.874 for the 7-day mean, and the probabilities are well calibrated. The gain is real but small, because the 7-day mean is already a strong rule.
- News, GDELT, diplomacy and Telegram warnings add nothing on top of alert history (ROC-AUC 0.875 to 0.893 for every richer feature set).
- A massive attack (300 or more drones and missiles) cannot be predicted at 18:00. The chosen model scores 0.45, worse than random, and the best rule only 0.54. There were only 10 such nights in the training period and the test period is a different phase of the war. At midnight the score rises to 0.65, but by then the attack has partly started.
- Moon phase, cloud cover and diplomatic events show no clear effect on attack size when compared with 2,000 placebo dates each.

The product is a Databricks dashboard. Its main page shows the probability of a night alert in every oblast for tonight. A streaming job fills it from new alert files and a weather forecast, using the same feature code as training.

If we started again, we would first change the target. We fixed the 300 threshold before looking at how often it happens, and choosing it from the data (or predicting the count directly) would have given the national tasks a fairer chance.

# 2. Technical architecture

## 2.1 Sources and ingestion

| Source | Size | Period | How it gets in |
|----------------------|-----------:|---------------------|--------------------|
| Air-raid alerts, Vadimkin open dataset (red alerts only) | 206,035 alerts | 2022-03 to 2026-12 | CSV download |
| Telegram: @kpszsu, @ssternenko, @lachentyt | 201,650 posts | 2022-02 to 2026-12 | scraper of the public web preview, no login |
| Events extracted from the posts by Claude Haiku | 45,093 events | 2022-02 to 2026-11 | Batch API, output fixed by a JSON schema |
| Air Force nightly reports (launched, shot down) | 1,354 nights | 2022-02 to 2026-12 | regex on @kpszsu posts, checked against the LLM |
| Weather, ERA5 reanalysis via Open-Meteo, 27 oblast centres | 47,331 oblast-nights | 2022-02 to 2026-12 | archive API |
| GDELT 1.0 events about Ukraine and Russia | 15.6 M events | 2022-02 to 2026-11 | daily export files, 16 GB raw |
| Diplomatic calendar, every event with a source | 42 events | 2022-02 to 2025-11 | hand-made CSV |

The LLM step needs a short explanation. Telegram posts are free text in Ukrainian. We sent the war-related ones through Claude Haiku with the Message Batches API and asked for a fixed JSON structure: event type, the date of the event (not of the post), the oblasts or Russian regions involved, weapons, counts of launched and shot down, killed and injured, target type. The whole run cost about three dollars. We did not trust the output blindly. Silver checks the event date against the publication date, nulls counts above physical limits and sends broken rows to quarantine. For the Air Force totals we also wrote a regex parser. When the two agree within 10% we keep the regex value; when they disagree we keep the LLM's reading, because the regex tends to count the same weapons twice.

## 2.2 Medallion layers

![Data flow from sources to the dashboard.](img/architecture.png)

**Bronze** keeps every source as it arrived, plus two columns: the load time and the source file. Nothing is changed here, so any later step can be rebuilt from bronze.

**Silver** is where the cleaning happens. Times are parsed as UTC and then converted to Kyiv time, with the summer and winter switch. Duplicates are removed (alerts get a SHA-256 id built from their key). Overlapping alerts in the same region are merged into one interval and then cut into hours. Rows that break a rule are not dropped silently: they go to a quarantine table together with the rule that rejected them and the full original record. Casualty posts are linked into incidents, so that "5 killed", "7 killed" and "9 killed" about the same strike count once, as 9.

One change in the source needed special care. In December 2025 alerts started to be announced per raion (district) instead of per oblast. A raw count of "oblast under alert" would jump at that date. We use the share of the oblast's raions under alert, averaged over the hour, which means the same thing before and after the switch.

**Gold** has two tables built for modelling. `national_day` has one row per night for the whole country (1,750 rows), and `oblast_day` one row per oblast per night (41,496 rows for 24 oblasts). Luhansk, Crimea and Sevastopol are left out because they are under alert nearly all the time. Kyiv City is a region of its own.

Each gold row carries the features and the target for one night. Feature columns follow naming rules (`_lag1` is yesterday, `_mean7` the average of the last 7 days, `nn_` describes the night being predicted). A test checks that every column in gold is either assigned to a feature set or explicitly excluded, so a new column cannot slip into a model by accident.

## 2.3 Time and leakage

Most of our bugs were about time, so we fixed one definition and tested it.

![What a row may use, and the two prediction moments.](img/time_windows.png)

A report day *d* runs from 18:00 on the previous day to 18:00 on *d*, Kyiv time. It matches how the Air Force reports ("у ніч на 19 листопада"). The forecast is made at 18:00 on *d* and may only use what happened before that moment. The one exception is the weather and moon of the coming night, because both can be forecast. We predict two windows: the whole night (18:00 to 07:00) and the late night (00:00 to 07:00). The second one exists so that we can compare a forecast at 18:00 with a nowcast made at midnight, when the evening alerts are already known.

Unit tests cover the switch to and from summer time and the window edges. The Spark result matched an independent pandas computation on all 1,749 days.

Before the final run we went through every feature looking for leaks. We found one real leak: the countdown to a diplomatic event started before the event was announced. It now starts on the announcement date. Two smaller issues we disclose rather than fix: casualty tolls include later updates (85 of 1,539 incidents grew after 18:00 the next day), and between 0.5% and 3.7% of LLM event dates may be set too early.

Two data problems are handled as missing values instead of zeros. The alert dataset has no records from 7 September to 1 November 2026, so those days are null; a zero would teach the model that those nights were quiet. And since November 2026 the source also has yellow alerts, which we do not count, so the series stays comparable with the past.

## 2.4 Data quality checks

The pipeline ends with 34 validation checks, and all 34 pass. They cover:

- reconciliation: bronze rows = silver rows + quarantined + duplicates (206,057 = 206,035 + 22 + 0 for alerts), and alert minutes computed from intervals = minutes in the hourly table (10,119,774 both ways);
- unique and non-null keys in every layer;
- value ranges, for example 0 ≤ launched ≤ 1,500 and 0 < alert minutes per hour ≤ 60;
- consistency rules, for example the 14 nights where the Air Force reported more shot down than launched are all marked low quality;
- coverage of every oblast and every night.

The results are a table (`silver.validation_results`) and a page of the dashboard.

## 2.5 Running on Databricks

Storage and compute switch automatically. Locally the pipeline runs Spark 4.0 and writes Parquet files. On Databricks it writes Delta tables in Unity Catalog (`workspace.airwar_bronze`, `airwar_silver`, `airwar_gold`) and runs on serverless compute. We picked Delta for the shared tables because the streaming job appends to them while the dashboard reads them, and Delta handles that safely. GDELT (16 GB of daily files) is the part that really needs Spark. Using Spark for the rest as well means batch processing, training and streaming share one code base.

Two jobs are defined as an asset bundle in the repository (`databricks.yml`, `resources/`) and deployed with `databricks bundle deploy`:

- `airwar_pipeline` builds bronze, silver and gold, then trains the five tasks in parallel, collects the results and runs the effect checks. Every training run is logged to MLflow. The best set-B models for the night alert and the massive attack are registered in Unity Catalog and get the alias `champion`.
- `airwar_stream` reads new files with Auto Loader, rebuilds the feature rows and scores them with the champion models (section 4).

# 3. Analysis

## 3.1 What the data looks like

A few facts shaped every later decision.

Alerts are very uneven across the country. On an average test night 46% of oblasts have at least one hour of alert, but the east and the border (Kharkiv, Sumy, Donetsk, Zaporizhzhia, Dnipro) have one almost every night, while Zakarpattia and the west rarely do. So the oblast itself already tells a lot.

Attack size is heavy-tailed. Over the whole period the median night has about 85 drones and missiles launched and the maximum is 823. The size also grows over time. The first night with 300 or more launched came only on 25 May 2025. In the test period 13% of nights reach 300 and the mean is 188 launched per night; in the training data the rate is 3.9% and the mean 79. So the model is trained on one phase of the war and tested on another.

Some data is missing in blocks, not at random. The alert source has a gap from 7 September to 1 November 2026, the LLM events end on 18 November 2026, and the diplomatic calendar ends in November 2025. The test period ends on 18 November 2026, the last day for which every source is available, so all feature sets are compared on the same nights.

## 3.2 Tasks and protocol

| Task | Level | Target | Base rate or mean | Metric |
|----|-------|-----------------------------------|-------------|----------|
| O1 | oblast | alert of at least 1 h between 18:00 and 07:00 | 46% | ROC-AUC |
| O1L | oblast | alert of at least 1 h between 00:00 and 07:00 | 38% | ROC-AUC |
| O2 | oblast | alert hours over the next report day | 4.5 h | MAE |
| N1 | country | 300 or more drones and missiles launched | 13% | ROC-AUC |
| N2 | country | number of drones and missiles launched | 188 | MAE |

ROC-AUC is the probability that the model gives a random night with the event a higher score than a random night without it. 0.5 means random ranking and 1 means perfect. MAE is the average absolute error in the target's own units (hours, or drones and missiles).

The inputs come in nested feature sets, each containing the one before:

- **A**: calendar, moon, darkness and forecast weather for the coming night, oblast location;
- **B**: plus own history (alerts today and in the past days, Air Force counts, nights since the last massive attack). This is the set used in the live product, since all of it is available in real time;
- **C**: plus news (GDELT), LLM events, casualties, strikes on energy, all lagged;
- **D**: plus the diplomatic calendar, Ukrainian strikes on Russia and Telegram-derived counts;
- **D+**: plus Telegram warning posts from 12:00 to 18:00 (words such as «масована», «Ту-95», «стратегічна авіація»).

For every task and set we trained a logistic or linear regression and gradient-boosted trees in Spark ML. The data is split by time, never at random: training up to March 2025, validation April to September 2025 (July to September for the national tasks, since earlier there are no massive nights to validate on), test from 1 October 2025 to 18 November 2026. The model, feature set and hyperparameters are chosen on validation only. The winner is refit on training plus validation and scored once on test. When a test number looks better than the one we chose, we report it but do not use it.

The models must beat four rules: same as last night, the 7-day mean, the average for the same month and weekday, and for N1 "due if the last massive attack was 7 or more nights ago". The last one comes from the CSIS estimate of about 8 days between big salvos in 2025.

## 3.3 Results

![Model chosen on validation against the best rule, test period. N1 at midnight is an upper bound (see text).](img/results_auc.png)

### Night alerts per oblast

Gradient-boosted trees on set B reach ROC-AUC 0.887 against 0.874 for the 7-day mean. The Brier score (mean squared error of the probability) drops from 0.138 to 0.128. The predicted probabilities are close to the observed rates: when the model says 70%, an alert happens on roughly 70% of those nights. For alert hours a linear model on set B has an MAE of 1.51 h against 1.63 h for the 7-day mean, with 4.5 h on an average day.

Adding more sources does not help. Sets C, D and D+ give ROC-AUC between 0.875 and 0.893 for O1, which is the same as set B within noise. For alert hours the extra features make the trees worse, a sign of overfitting. The strongest features are the 28-day mean of night alert hours in the oblast, whether there was an alert yesterday, longitude and the national launch count.

### Massive attacks

At 18:00 the model chosen on validation (gradient-boosted trees on D+) scores 0.45 on test, below random. The 7-night rule scores 0.54, barely above. For the number launched, the chosen model has an MAE of 124 while the 7-day mean has 97.6. On the test series the model stays near 100 every night and never predicts a spike: trained mostly on small nights, it has learned to predict a typical night. Two other models looked better on test (a linear model on set D with ROC-AUC 0.60, and a linear model on set B with MAE 93.9), but both were weak on validation. Picking them now would mean choosing by test score, so we do not claim them.

We see two reasons. There were only 10 nights with 300 or more launched in training, too few to learn from. And the test period is a different regime, with three times as many massive nights and more than twice the average size. Our reading is that the size of an attack is a decision of the attacker, made for reasons that are not in our inputs.

### Forecast at 18:00 against nowcast at midnight

For late-night alerts (00:00 to 07:00) waiting until midnight helps: ROC-AUC rises from 0.865 to 0.892, against 0.853 for the 7-day mean. This comparison is fair because the target starts after midnight. For massive attacks the midnight score is 0.65, but the Air Force gives one count for the whole night, so at midnight the model already sees the first part of the attack it is predicting. We treat 0.65 as an upper bound, not as a forecast. Telegram warning posts add little in either case; the gain at midnight comes from the evening alerts.

## 3.4 Do the moon, clouds or diplomacy matter?

Our first research question asked whether some outside conditions come before bigger attacks. We tested three with placebo comparisons. For the moon and cloud cover we split the nights from July 2024 to November 2026 (840 nights) into four equal groups and compared the massive-attack rate in the top group with the bottom one. The placebo is the same series shifted by 14 to 90 days, done 2,000 times (for the moon, shifts close to a whole lunar month are skipped). For diplomacy (January 2023 to November 2026) we compared the average number launched in the 7 nights after each event with the 7 nights before, against 2,000 sets of random dates.

![Observed difference against the range of 2,000 placebo differences.](img/effects.png)

Moon brightness shows no effect (p = 0.57). Talks and summits are followed by somewhat larger attacks (+26 per night) and ultimatums and sanctions by smaller ones (−43), but both stay inside the placebo range (p = 0.11 and 0.24), and there are only 14 and 3 such events. Cloud cover is the only result with p below 0.05 (p = 0.04). We still do not count it: it is one of five tests, so one such result is expected by chance, and the four cloud groups do not change in order (the third group is the highest, not the fourth).

## 3.5 Conclusions

1. Whether an oblast gets a night alert is predictable at 18:00, mostly from where it is and what happened in the last weeks. A model does a little better than the 7-day mean and gives calibrated probabilities.
2. The size of tonight's attack is not predictable from the public data we used. The result is negative, and it held for every feature set.
3. Context sources (news, diplomacy, Telegram warnings) did not improve any forecast. Most of what they know is already reflected in the alert history.

# 4. Data product guide

## 4.1 Who it is for

The product answers one question for a person in Ukraine at 18:00: how likely is an air-raid alert in my oblast tonight? It can also serve as a quick overview of the country for a news editor or a regional administration planning the night. It does not try to predict where a strike will land.

## 4.2 The dashboard

The Databricks AI/BI dashboard "Air attack lakehouse" has three pages.

![The Tonight page during the live run for the night of 9 to 10 December 2026.](img/dashboard_tonight.png)

**Tonight** is the main page.

- *P(night alert) by oblast* shows, for every oblast, the probability of at least one hour of alert between 18:00 and 07:00, sorted from highest to lowest. On 9 December the east and the border (Kharkiv, Zaporizhzhia, Dnipro, Sumy, Donetsk) were at 0.97 to 0.98 and the west at about 0.3.
- *Mean P(night alert) over 24 oblasts* is the share of the country expected to have an alert (0.52).
- *National: P(massive attack)* is the probability of 300 or more launched (0.17). Section 3.3 explains why this number should not be trusted.
- *Last scoring* tells you which night the forecast is for (`night_of` is the date of the morning), whether it came from replayed or live data, the time of the newest input, when it was scored and which model versions were used.
- The two replay widgets compare a past night's forecast with what happened. *Hits and misses* marks a call as a hit when it was right at a 0.5 threshold. For 23 November 2026 the model expected alerts in 54% of oblasts and they happened in 29%, so that night it over-warned in the centre.

**Model** shows the test results for every task, feature set and model next to the rules, the test-period series, the calibration plot, the top features and the placebo checks.

**Data** shows the size and date range of every table and the 34 validation checks.

## 4.3 How the stream works

`scripts/stream_producer.py` writes JSON files into a Unity Catalog volume. It has two modes.

- **Replay** walks through a past period hour by hour (with `--speed 60`, one simulated hour per second). For each hour it writes the part of every alert inside that hour, since an alert's end is never known in advance. It also writes the next night's weather at 17:00 and the Air Force count at 09:00. Since the outcome is known, the forecast can be checked.
- **Live** writes the latest alert CSV, the Open-Meteo forecast for the 24 oblast centres and the latest Air Force morning summary.

The job `airwar_stream` then reads the new files with Auto Loader, appends them to bronze, joins them with the recent history, rebuilds the feature rows with the same functions used in training, loads the champion models and writes probabilities to `gold.predictions_live`. Serverless compute only supports the "process everything available, then stop" trigger, so the job is run after each batch of files, by hand or on a schedule.

## 4.4 Running it

```bash
# build the tables, train, register the champions
databricks bundle deploy -t dev
databricks bundle run airwar_pipeline -t dev

# replay: land files, then score what has landed
python scripts/stream_producer.py --mode replay \
    --from 2026-11-20T00:00 --speed 60
databricks bundle run airwar_stream

# live
python scripts/stream_producer.py --mode live --once
databricks bundle run airwar_stream --params mode=live

# start a new replay; create or update the dashboard
databricks bundle run airwar_stream --params reset=true
python scripts/make_dashboard.py
```

Refresh the dashboard after each scoring run. Setup of the raw data and the local run are described in the README.

## 4.5 Known limits

- In live mode the alert CSV lags about one day behind real time, so the newest evening is missing and the run is marked as having incomplete features.
- The model was trained on reanalysis weather (what the weather was) but scores a forecast in live mode, which is less accurate.
- The massive-attack probability is shown for completeness. It is not reliable.

# 5. Limitations and lessons learned

The biggest mistake was choosing the target before looking at the data. With a threshold of 300 there were only 10 positive nights in training, and their share went from 3.9% to 13% in test. A lower threshold taken from the distribution, or a count model for the number launched, would have given the national tasks a fairer chance. We would do the exploratory analysis first next time.

Time handling took more effort than the models. The 18:00 day, summer time, the switch to raions and the data gaps each caused a bug before we wrote a rule for it. The tests on the time windows were worth writing early.

Some limits come from the data. The model learned on reanalysis weather and runs on a forecast in live mode; training on archived forecasts would remove that gap. LLM events stop on 18 November 2026 because we had no API key after that, the diplomatic calendar ends in November 2025, and the alert source has a gap in autumn 2026. The effect checks rest on small samples: three ultimatums or fourteen summits cannot show a small effect even if one exists.

Next we would choose the threshold from the data or model the count directly, train on archived forecasts, add more Telegram channels, and estimate attack size per oblast instead of only for the whole country.

# 6. References and data sources

**Data**

1. Vadimkin, *Ukrainian air-raid sirens dataset*, official alert intervals. <https://github.com/Vadimkin/ukrainian-air-raid-sirens-dataset>
2. Telegram public channels: Air Force of Ukraine <https://t.me/s/kpszsu>, Serhii Sternenko <https://t.me/s/ssternenko>, «Лачен пише» <https://t.me/s/lachentyt>.
3. Open-Meteo historical weather API (ECMWF ERA5 reanalysis) and forecast API. <https://open-meteo.com>
4. The GDELT Project, GDELT 1.0 daily event exports. <https://www.gdeltproject.org>
5. Diplomatic calendar compiled by the team from news sources, one source link per event: `data_ref/diplomacy_events.csv`.
6. Moon and darkness computed with the `astral` Python library. <https://github.com/sffjunkie/astral>

**Related work**

7. B. Pavlyshenko, M. Pavlyshenko, random-forest prediction of air-raid alert onset per oblast, arXiv:2411.14625, 2024. <https://arxiv.org/abs/2411.14625>
8. CSIS Futures Lab, *Russia's massed strikes strategy*, 2025. <https://www.csis.org/analysis/russias-massed-strikes-strategy-coercion-salvo>
9. B. Hukovych et al., *Predicting missile and drone destruction*, 2025. <https://hukovychb.github.io/media/docs/Predicting-Missile-and-Drone-Destruction.pdf>
10. P. Ivaniuk, *Massive missile attacks on Ukraine*, Kaggle dataset. <https://www.kaggle.com/datasets/piterfm/massive-missile-attacks-on-ukraine>
11. Institute for Science and International Security <https://isis-online.org> and Kyiv Dialogue, *Ukraine Air War Monitor* <https://kyiv-dialogue.org>: monthly counts of launched and intercepted drones.

**Software**

Apache Spark 4.0 (PySpark, Spark ML, Structured Streaming), Databricks (Unity Catalog, Delta Lake, Auto Loader, asset bundles, AI/BI dashboards), MLflow, Anthropic Claude Haiku via the Message Batches API.

Code: <https://github.com/Oleksii-Lasiichuk/big-semester-project>
