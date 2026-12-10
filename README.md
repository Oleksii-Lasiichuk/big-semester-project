<p align="center">
  <img src="assets/logo/ucu_logo.png" alt="Ukrainian Catholic University" width="110">
</p>

<h1 align="center">Russian Air Attacks on Ukraine and Air-Raid Alerts, 2022–2026</h1>
<p align="center"><b>A Lakehouse Pipeline on Databricks</b></p>
<p align="center"><em>"Big Data Processing Technologies" Course — Ukrainian Catholic University</em></p>

<p align="center">
  <img alt="Python" src="https://img.shields.io/badge/Python-3.10+-3776AB?logo=python&logoColor=white">
  <img alt="PySpark" src="https://img.shields.io/badge/PySpark-4.0-E25A1C?logo=apachespark&logoColor=white">
  <img alt="Databricks" src="https://img.shields.io/badge/Databricks-Asset%20Bundle-FF3621?logo=databricks&logoColor=white">
  <img alt="Delta Lake" src="https://img.shields.io/badge/Delta%20Lake-medallion-00ADD4?logo=delta&logoColor=white">
  <img alt="MLflow" src="https://img.shields.io/badge/MLflow-tracking-0194E2?logo=mlflow&logoColor=white">
  <br/>
</p>

<p align="center">
  <b>Team BIG</b>
</p>

<table align="center">
  <tr>
    <td align="center" width="180">
      <a href="https://github.com/ruzhylopv">
        <img src="https://github.com/ruzhylopv.png?size=200" width="110" alt="Pavlo Ruzhylo"/><br/>
        <b>Pavlo Ruzhylo</b>
      </a><br/>
      <sub>@ruzhylopv</sub>
    </td>
    <td align="center" width="180">
      <a href="https://github.com/dhvgop-i">
        <img src="https://github.com/dhvgop-i.png?size=200" width="110" alt="Ivan Maksymchuk"/><br/>
        <b>Ivan Maksymchuk</b>
      </a><br/>
      <sub>@dhvgop-i</sub>
    </td>
    <td align="center" width="180">
      <a href="https://github.com/Oleksii-Lasiichuk">
        <img src="https://github.com/Oleksii-Lasiichuk.png?size=200" width="110" alt="Oleksii Lasiichuk"/><br/>
        <b>Oleksii Lasiichuk</b>
      </a><br/>
      <sub>@Oleksii-Lasiichuk</sub>
    </td>
  </tr>
</table>

<p align="center">
  <a href="proposal/Lasiichuk-Ruzhylo-Maksymchuk.pdf"><img alt="Project proposal (PDF)" src="https://img.shields.io/badge/Project%20proposal-PDF-B31B1B"></a>
</p>

---

## In short

Every evening in Ukraine people ask the same thing: will there be an alert tonight, and will it be a big attack? We checked how much of the answer is already in the data at 18:00.

We joined seven sources from February 2022 to December 2026 into one lakehouse: 206k official air-raid alerts, 202k Telegram posts (Air Force, @ssternenko, @lachentyt), 45k events extracted from those posts by Claude Haiku, Air Force counts of launched drones and missiles, night weather for 27 oblast centres, 15.6M GDELT news events (16 GB raw) and a sourced calendar of 42 diplomatic events. PySpark turns them into bronze, silver and gold tables that pass all 34 data checks. The same code runs on a laptop and on Databricks, where one job trains the models and another scores tonight from streamed files.

Each model was chosen on 2025 validation data and scored once on a period it never saw, 1 October 2025 to 18 November 2026.

| Question | Answer | Model | Best simple rule |
|---|---|---:|---:|
| Will my oblast have a night alert (at least 1 h between 18:00 and 07:00)? | yes | ROC-AUC 0.887 | 0.874, 7-day mean |
| How many hours of alert tomorrow? | within 1.5 h | MAE 1.51 h | 1.63 h, 7-day mean |
| Will tonight be a massive attack (300+ drones and missiles), asked at 18:00? | no | ROC-AUC 0.45 | 0.54, 7 nights since the last one |
| The same, asked at midnight | partly | ROC-AUC 0.65\* | 0.54 |
| Do the moon, clouds or diplomacy change attack size? | no clear effect against 2,000 placebo dates each | | |

What we learned:

- An oblast's alerts over the last weeks explain most of tonight. News, GDELT, diplomacy and Telegram warnings added nothing on top (ROC-AUC 0.875 to 0.893 for every richer feature set).
- The size of an attack is the attacker's decision. Only 10 nights with 300+ launched fell in the training period, while 13% of test nights reached it, against 3.9% in training. We fixed the 300 threshold before looking at the data, and we would not do that again.
- \* The Air Force gives one count per night, so at midnight the model already sees the start of the attack it predicts. We report 0.65 as an upper bound.

The product is a Databricks dashboard. Its main page gives the probability of a night alert in every oblast for tonight, refreshed by a streaming job that uses the same feature code as training.

<p align="center"><img src="assets/report/dashboard_tonight.png" width="820" alt="Tonight page of the dashboard, night of 9 to 10 December 2026"></p>

---

## Contents

- [Motivation](#motivation)
- [Research questions](#research-questions)
- [Data sources](#data-sources)
- [Architecture](#architecture)
- [Tables](#tables)
- [LLM enrichment of Telegram posts](#llm-enrichment-of-telegram-posts)
- [Modelling](#modelling)
- [Streaming demo](#streaming-demo)
- [Repository layout](#repository-layout)
- [Running the pipeline](#running-the-pipeline)
- [Conventions and design decisions](#conventions-and-design-decisions)
- [Status](#status)
- [Use of AI assistants](#use-of-ai-assistants)
- [Related work](#related-work)

## Motivation

Public work on the air war over Ukraine is mostly descriptive. Projects count launched and intercepted drones per month, or predict alert onset from alert history alone. We found no open dataset that joins **alerts, attack sizes, weather, news, diplomacy and Ukrainian strikes on Russia** at the *date × oblast* level. We also found no open structured dataset of Ukrainian strikes on Russian territory, or of civilian-casualty reports extracted from Telegram.

This project builds that dataset as a medallion lakehouse (bronze → silver → gold) in PySpark. It runs locally on Parquet or on Databricks as Delta tables, and models are trained on top of it.

## Research questions

1. Do **weather conditions** (cloud cover, wind, precipitation), **moon phase and darkness**, **diplomatic events** and **Ukrainian strikes on Russia** come before changes in attack intensity? We test this with event studies against placebo dates.
2. Can we forecast **next-night attack size** (national) and **next-day alert duration per oblast** better than naive baselines (persistence, 7-day mean)?
3. How large are civilian casualties per oblast and incident, once repeated and revised Telegram reports are deduplicated?

## Data sources

| Source | What we take | Ingestion |
|---|---|---|
| [Ukrainian air-raid sirens dataset](https://github.com/Vadimkin/ukrainian-air-raid-sirens-dataset) | Official alert intervals at oblast, raion and hromada level, 2022–2026 | CSV → `bronze.alerts` |
| Telegram public channels: [@kpszsu](https://t.me/s/kpszsu) (Air Force), [@ssternenko](https://t.me/s/ssternenko), [@lachentyt](https://t.me/s/lachentyt) | Air Force nightly summaries, news on attacks, casualties, strikes on Russia, diplomacy, energy | [`scripts/tg_export.py`](scripts/tg_export.py) scrapes the web preview (no login) → JSONL |
| LLM extraction over Telegram posts | Structured events (see [below](#llm-enrichment-of-telegram-posts)) | [`scripts/llm_extract_batch.py`](scripts/llm_extract_batch.py) → `bronze.llm_events` |
| [Open-Meteo historical weather](https://open-meteo.com) (ERA5) | Hourly temperature, humidity, precipitation, snow, cloud cover, wind for 27 oblast centres | [`scripts/fetch_weather.py`](scripts/fetch_weather.py) → `bronze.weather_hourly` |
| [GDELT 1.0 events](https://www.gdeltproject.org) | Daily events where an actor is UKR/RUS or the event is located in Ukraine/Russia | [`scripts/fetch_gdelt.py`](scripts/fetch_gdelt.py) → `bronze.gdelt_events` |
| Curated reference data | Diplomatic calendar ([`data_ref/diplomacy_events.csv`](data_ref/diplomacy_events.csv)), UA/RU holidays, oblast and Russian-region dictionaries | [`src/pipeline/reference.py`](src/pipeline/reference.py), [`calendars.py`](src/pipeline/calendars.py) |
| Astronomy ([`astral`](https://github.com/sffjunkie/astral)) | Moon illumination at local midnight, darkness hours in Kyiv | computed in `silver.dim_night` |

## Architecture

```mermaid
flowchart LR
    subgraph Sources
        A[Air-raid alerts CSV]
        T[Telegram channels]
        W[Open-Meteo API]
        G[GDELT daily exports]
        R[Reference CSVs and calendars]
    end

    T -->|tg_export.py| TJ[(posts JSONL)]
    TJ -->|llm_extract_batch.py<br/>LLM + JSON schema| L[(events_llm.jsonl)]
    TJ -->|regex parser| AF[(kpszsu_daily.csv)]

    subgraph Bronze["Bronze: raw + ingestion metadata"]
        B1[alerts]
        B2[tg_posts]
        B3[llm_events]
        B4[af_regex]
        B5[weather_hourly]
        B6[gdelt_events]
    end

    A --> B1
    TJ --> B2
    L --> B3
    AF --> B4
    W -->|fetch_weather.py| B5
    G -->|fetch_gdelt.py| B6

    subgraph Silver["Silver: cleaned, typed, deduplicated, quarantined"]
        S1[alerts, intervals,<br/>oblast_hourly]
        S2[tg_events, casualty_*,<br/>strikes_on_russia]
        S3[af_nightly]
        S4[weather_night]
        S5[gdelt_daily,<br/>gdelt_oblast_daily]
        S6[dim_*, holidays,<br/>diplomacy, energy]
        Q[quarantine_* tables]
    end

    B1 --> S1
    B2 & B3 --> S2
    B4 & S2 --> S3
    B5 --> S4
    B6 --> S5
    R --> S6
    S1 & S2 -.rejected rows.-> Q

    subgraph Gold["Gold: model-ready features"]
        N[national_day]
        O[oblast_day]
    end

    S1 & S2 & S3 & S4 & S5 & S6 --> N
    N --> O
    S1 & S2 & S4 & S5 --> O

    O & N -->|train_models.py| M[Spark ML LR + GBT<br/>+ MLflow + UC registry]
```

The same code runs in two modes, switched automatically by [`src/pipeline/io.py`](src/pipeline/io.py):

| | Local | Databricks |
|---|---|---|
| Spark | `local[*]`, Spark 4.0 | serverless compute |
| Storage | Parquet under `data/lake/<layer>/<table>` | Unity Catalog Delta tables `workspace.airwar_<layer>.<table>` |
| Raw files | `data/` | `/Volumes/workspace/airwar_bronze/raw` |
| MLflow | off (results printed) | experiment `/Users/<you>/airwar_models` |

## Tables

### Bronze

The raw files are kept unchanged, with two extra columns added: `_ingested_at` and `_source_file`.

`alerts` · `tg_posts` · `llm_events` · `af_regex` · `weather_hourly` (Open-Meteo arrays flattened to one row per oblast-hour) · `gdelt_events`

### Silver

| Table | Grain | Notes |
|---|---|---|
| `dim_oblast`, `dim_raion`, `dim_ru_region`, `dim_night` | reference | 27 oblasts with ISO 3166-2 ids (UA05 … UA85), centres, occupation/frontline flags; moon and darkness per night |
| `alerts` | one alert | Parsed to UTC, joined to oblasts, deduplicated, `alert_id` = SHA-256 of the key |
| `alerts_oblast_intervals`, `alerts_raion_intervals` | merged interval | Overlapping or touching alerts merged per oblast / raion |
| `alerts_oblast_hourly` | oblast × UTC hour | `alert_minutes_any` (any part of the oblast under alert) and `alert_minutes_share` (mean across raions; comparable before and after the December 2025 switch to raion-level alerts) |
| `tg_posts`, `tg_events` | post | LLM output validated, dates checked, out-of-range counts nulled, strikes on Russia re-classified against a region dictionary |
| `casualty_posts`, `casualty_incidents`, `casualty_daily` | post / incident / oblast × day | Repeated and revised casualty reports linked into incidents; final toll = max reported |
| `strikes_on_russia` | day × region × target | `confidence = high` when ≥ 2 channels report it |
| `af_nightly` | night | Air Force launched / shot-down totals: regex parser cross-checked against the LLM, with conflict and quality flags |
| `weather_night` | oblast × night | 18:00–06:59 Kyiv-time aggregates |
| `gdelt_events`, `gdelt_daily`, `gdelt_oblast_daily` | event / day / oblast × day | Mention-weighted tone and Goldstein scale for dyads such as RU→UA conflict, US↔RU diplomacy, threats by Russia |
| `holidays`, `diplomacy_calendar`, `diplomacy_daily`, `energy_events` | day | Calendar features and Telegram diplomacy / energy-strike counts |
| `quarantine_alerts`, `quarantine_tg_events` | rejected row | `table`, `rule`, `record_key`, full JSON `payload` |
| `validation_results` | check | Output of [`validation.py`](src/pipeline/validation.py) |

### Gold

| Table | Grain | Contents |
|---|---|---|
| `national_day` | day, 2022-02-24 → today | Launched / shot down, mean alert share, strikes on Russia by target, civilian casualties, energy strikes, diplomacy signals, GDELT tone; lags 1/2/3/7 and rolling means 3/7/28; moon, darkness, holidays, days since/until diplomatic events, days since the last big (≥ 300) attack; targets `y_next_launched`, `y_next_big_attack`, `y_next_alert_hours_share_avg` |
| `oblast_day` | day × oblast (24 oblasts, 2022-03-15 → 2026-12-07) | Alert hours (any / share / night), local casualties, energy posts, attack posts, GDELT conflict, night weather; per-oblast lags; lagged national context (`nat_*`); targets `y_next_alert_hours_share`, `y_next_night_alert_hours_share` |
| `model_comparison`, `predictions_<task>`, `reliability`, `model_top_features`, `effect_placebo` | test period | Model results next to the baselines, written by `train_models.py` and `effect_checks.py` |
| `predictions_live` | scoring run × oblast | Written by the streaming job |

Luhansk, Crimea and Sevastopol are left out of `oblast_day`. They are under near-permanent alert, so the alert data says little about them.

## LLM enrichment of Telegram posts

[`scripts/llm_extract_batch.py`](scripts/llm_extract_batch.py) turns Ukrainian-language Telegram posts into structured records:

1. **`prepare`**: deduplicates posts and keeps the war-relevant ones with a Ukrainian keyword filter. It also parses Air Force nightly summaries with a rule-based regex (`kpszsu_daily.csv`), which serves as an independent cross-check.
2. **`submit` / `status` / `collect`**: sends the posts through the Message Batches API with **Claude Haiku 5.5**. Output is constrained to a strict JSON schema, and the system prompt is cached. `probe` sends one test request and `--sample N` submits a pilot batch.

Extracted fields:

| Field | Values |
|---|---|
| `event_type` | `russian_attack_on_ukraine`, `ukrainian_strike_on_russia`, `casualties_update`, `air_defense_summary`, `diplomacy_politics`, `frontline`, `energy_outage`, `other` |
| `event_date` | event date (not the publication date), resolved from phrases such as "вчора" and "у ніч на" |
| `ua_oblasts`, `ru_regions` | where it happened |
| `weapons` | `shahed`, `jet_shahed`, `decoy_drone`, `ballistic_missile`, `cruise_missile`, `kh22_onyx`, `glide_bomb_kab`, … |
| `launched`, `shot_down`, `killed`, `injured`, `children_killed` | numbers stated in the post, otherwise `null` |
| `target_type` | `energy`, `residential`, `oil_refinery_or_depot`, `airfield`, `industry_defense`, … |
| `is_count_update`, `actors`, `diplomacy_signal`, `summary_en` | revision flag, political actors, diplomatic tone, one-sentence English summary |

The silver layer does not take the model's output at face value:
- event dates must fall within 0–7 days before publication;
- counts above physical limits go to quarantine;
- `shot_down > launched` is nulled;
- "strikes on Russia" are re-checked against a dictionary of Russian regions, and posts about occupied Ukrainian territory are re-labelled;
- civilian casualty fields are kept only for Russian attacks with a named oblast.

> The proposal planned to use the open-weight Gemma 4 on Kaggle GPUs. The current implementation uses Claude Haiku 5.5 through the Batch API.

## Modelling

[`scripts/train_models.py`](scripts/train_models.py) trains Spark ML models for four tasks. A row is day *d*, known at 18:00 Kyiv time; the target is the night that starts then.

| Id | Level | Target | Type |
|---|---|---|---|
| N1 | national | next night is a massive attack (launched ≥ 300) | classification |
| N2 | national | next night's launched drones + missiles (model on `log1p`) | regression |
| O1 | oblast | next night (18:00–07:00) has ≥ 1 h of alert (raion share) | classification |
| O2 | oblast | next day's alert hours (raion share) | regression |
| O1L | oblast | alerts 00:00–07:00 ≥ 1 h (target of the midnight nowcast) | classification |

**Feature sets** ([`src/pipeline/features.py`](src/pipeline/features.py)), each adding to the previous one:

| Set | Adds |
|---|---|
| A | calendar and nature of the predicted night (`nn_*`: moon, darkness, weekday, holidays, weather), oblast geography |
| B | **fair model**: own history (today's and past alerts, Air Force counts, days since a massive attack) |
| C | context: GDELT, announced diplomacy events, strikes on Russia, energy, casualties (all lagged) |
| D | channel model: Telegram-derived counts (attack posts, LLM diplomacy counts; lagged) |
| D+ | warning posts on @ssternenko / @lachentyt 12:00–18:00 Kyiv time today |
| B24, D+24 | **midnight nowcast**, labelled separately: + alerts 18:00–24:00 (B24) or + warning posts 18:00–24:00 (D+24) |

Every gold column must match a feature pattern or the explicit exclusion list, so a new column cannot slip into a model.

**Models and evaluation.** Logistic / linear regression (standardised, median imputation) and gradient-boosted trees, tuned on validation (2025-04-01 → 2025-09-30; national tasks: 2025-07-01 → 2025-09-30, as no night before April 2025 reaches 300 launched), refit on everything before 2025-10-01 and scored once on the test period 2025-10-01 → 2026-11-18 (the last day with LLM coverage, so all sets use the same rows). Baselines: persistence, 7-day mean, climatology (month × weekday, × oblast), and for N1 a "≥ 7 nights since the last massive attack" rule. Metrics: ROC-AUC, PR-AUC, Brier score, log loss and a reliability table; MAE and RMSE for regressions.

Outputs: `gold.model_comparison`, `gold.predictions_<task>`, `gold.reliability`, `gold.model_top_features`, `gold.feature_sets`; one MLflow run per task × set × model; the best set-B models for N1 and O1 registered in Unity Catalog as `workspace.airwar_gold.big_attack_n1` / `night_alert_o1` with alias `champion`.

**Effect checks** ([`scripts/effect_checks.py`](scripts/effect_checks.py)): massive-attack rate by moon-illumination and cloud-cover quarter, compared with the same series shifted by 14–90 days; launches in the 7 nights after vs before diplomacy events, compared with random placebo dates.

## Streaming demo

[`scripts/stream_producer.py`](scripts/stream_producer.py) lands JSON files in `/Volumes/workspace/airwar_bronze/stream/{alerts,weather,af}`. In **replay** mode it walks simulated time hour by hour and writes, per hour, the part of every alert inside that hour (an alert's end is never known early), the next night's weather at 17:00 and the Air Force count at 09:00. In **live** mode it writes the latest Vadimkin CSV alerts, the Open-Meteo forecast for the 24 oblast centres and the Air Force morning summary.

The job `airwar_stream` ([`scripts/stream_score.py`](scripts/stream_score.py)) reads them with Auto Loader (`trigger(availableNow=True)`, the only trigger on serverless), appends to `airwar_bronze.stream_*`, rebuilds the feature rows with the same silver/gold functions used for training, loads the champions by alias and appends to `gold.predictions_live`.

```bash
python scripts/stream_producer.py --mode replay --from 2026-11-20T00:00 --speed 60   # 1 simulated hour per second
databricks bundle run airwar_stream                                                  # score what has landed
python scripts/stream_producer.py --mode live --once && databricks bundle run airwar_stream --params mode=live
databricks bundle run airwar_stream --params reset=true                              # start a new replay
```

The AI/BI dashboard "Air attack lakehouse" (pages Tonight, Model, Data) is built by [`scripts/make_dashboard.py`](scripts/make_dashboard.py).

## Repository layout

```
├── databricks.yml              # Databricks asset bundle (target: dev)
├── resources/pipeline.job.yml  # Job: bronze_silver_gold → train_* (parallel) → collect, effect_checks
├── resources/stream.job.yml    # Job: airwar_stream (Auto Loader → scoring)
├── requirements.txt
├── data_ref/
│   └── diplomacy_events.csv    # hand-curated diplomatic / military milestones
├── proposal/                   # project proposal (PDF)
├── scripts/
│   ├── tg_export.py            # Telegram web-preview scraper
│   ├── fetch_weather.py        # Open-Meteo archive download
│   ├── fetch_gdelt.py          # GDELT 1.0 daily export download + UA/RU filter
│   ├── llm_extract_batch.py    # LLM extraction (Batch API) + Air Force regex parser
│   ├── run_pipeline.py         # bronze → silver → gold → validation
│   ├── train_models.py         # tasks × feature sets × models vs baselines, MLflow, UC registry
│   ├── effect_checks.py        # moon / cloud / diplomacy checks with placebo dates
│   ├── stream_producer.py      # replay / live files for the streaming demo
│   ├── stream_score.py         # Auto Loader + scoring job
│   └── make_dashboard.py       # AI/BI dashboard definition
├── src/pipeline/
│   ├── io.py                   # Spark session + read/write (Parquet locally, Delta on Databricks)
│   ├── bronze.py               # raw ingestion with metadata
│   ├── silver.py               # cleaning, dedup, quarantine, interval merging, incident linking
│   ├── gold.py                 # national_day and oblast_day feature tables
│   ├── features.py             # feature sets A, B, C, D, D+, B24, D+24
│   ├── validation.py           # data-quality checks
│   ├── reference.py            # oblasts, Russian regions, GDELT columns and FIPS map
│   └── calendars.py            # UA / RU holidays
└── tests/                      # pytest: silver logic, Kyiv-time windows, feature sets
```

## Running the pipeline

### Prerequisites

- Python 3.10+ and **Java 17 or 21**, needed by Spark 4 (a Temurin 21 install is picked up automatically on macOS)
- An `ANTHROPIC_API_KEY` in `.env`, only for the LLM extraction step
- The [Databricks CLI](https://docs.databricks.com/dev-tools/cli/) with a profile named `OWN`, only for Databricks runs

```bash
python -m venv .venv && source .venv/bin/activate
pip install -r requirements.txt
```

### 1. Collect raw data

```bash
# Telegram (repeat for ssternenko, lachentyt)
python scripts/tg_export.py kpszsu --since 2022-02-24 --out data/telegram/kpszsu.jsonl

# Weather and news
python scripts/fetch_weather.py --start 2022-02-20 --end 2026-11-15
python scripts/fetch_gdelt.py   --start 2022-02-24 --end 2026-11-18 --workers 4

# Alerts: download official_data_en.csv from the sirens dataset into data/raw/alerts/
```

### 2. Extract events with the LLM

```bash
python scripts/llm_extract_batch.py prepare
python scripts/llm_extract_batch.py probe
python scripts/llm_extract_batch.py submit --sample 200   # pilot
python scripts/llm_extract_batch.py submit                # everything else
python scripts/llm_extract_batch.py status
python scripts/llm_extract_batch.py collect               # → data/llm/events_llm.jsonl + cost report
```

Expected raw layout (relative to `data/` locally, or to the `raw` volume on Databricks):

```
raw/alerts/official_data_en.csv
raw/weather/<oblast_id>.json
raw/gdelt/<YYYYMMDD>.csv.gz
telegram/*.jsonl
llm/events_llm.jsonl
llm/kpszsu_daily.csv
```

### 3. Build the lakehouse and train

```bash
python scripts/run_pipeline.py                         # all steps
python scripts/run_pipeline.py --only telegram,gold    # selected steps
python scripts/train_models.py --tasks N1,O1 --no-register
python scripts/effect_checks.py
pytest tests/
```

Pipeline steps: `reference`, `alerts`, `telegram`, `af`, `weather`, `gdelt`, `context`, `gold`, `validate`. The last step prints a `PASS` / `FAIL` line for every data-quality check.

### 4. On Databricks

First upload the raw files to `/Volumes/workspace/airwar_bronze/raw`. Then deploy and run the job:

```bash
databricks bundle deploy -t dev
databricks bundle run airwar_pipeline -t dev
# subset of steps:
databricks bundle run airwar_pipeline -t dev --params only=gold,validate
```

The job `airwar_pipeline` runs on serverless compute: `bronze_silver_gold`, then one training task per prediction task in parallel, `collect_results` and `effect_checks`. Set `PIPELINE_CATALOG` to use a catalog other than `workspace`.

## Conventions and design decisions

- **All timestamps are UTC.** Local Kyiv time is used only to define days.
- **`report_day` runs from 18:00 to 18:00 Kyiv time** and is named after the morning it ends in. This matches the Air Force reporting window: "у ніч на 19 листопада" (18:00, 18 Nov → 08:00, 19 Nov) falls in report day 19 Nov.
- **No leakage in gold.** Anything derived from events (alerts, launches, strikes, casualties, news) enters only with a lag of at least 1 day. Weather, moon, weekday and holidays enter for the same day, because they are known or forecast in advance.
- **Quarantine instead of silent drops.** Rejected rows keep the rule that rejected them and the full payload.
- **Two alert measures.** In December 2025 alerts moved from oblast level to raion level. `alert_minutes_share` averages over raions, so it stays comparable across the switch.
- **Regex vs LLM reconciliation.** For Air Force totals, the regex value is used when it agrees with the LLM within 10 %. On conflict, the LLM's reading of the whole post is used, because the regex tends to double-count. 2022 summaries are marked low quality.
- **Validation** checks reconciliation (bronze = silver + quarantine + duplicates), unique keys, non-null keys, value ranges, reference integrity and coverage, across all layers.

## Status

Done:

- [x] Bronze, silver and gold layers for all seven sources, 34 of 34 validation checks passing
- [x] LLM extraction of Telegram posts with a JSON schema and a regex cross-check
- [x] Models for N1, N2, O1, O1L and O2 on feature sets A–D+ (LR and GBT) against baselines, tracked in MLflow, champions in Unity Catalog
- [x] Forecast at 18:00 vs nowcast at midnight
- [x] Effect checks (moon, cloud cover, diplomacy) against placebo dates
- [x] Leakage review of features and targets
- [x] Databricks asset bundle with the `airwar_pipeline` and `airwar_stream` jobs
- [x] Streaming demo (replay and live) and the AI/BI dashboard (Tonight, Model, Data)
- [x] Presentation

Not done:

- [ ] Extraction accuracy on ~200 hand-labelled posts
- [ ] Count models for the number launched
- [ ] Genie space over the gold tables

## Use of AI assistants

Coding help, the Claude Haiku extraction of Telegram posts, drafting.

## Related work

1. Pavlyshenko & Pavlyshenko, [arXiv:2411.14625](https://arxiv.org/abs/2411.14625) (2024): random forests predicting alert onset per oblast 5–15 minutes ahead from alert history. They do not use attack size, weather or news.
2. CSIS Futures Lab, [*Russia's massed strikes strategy*](https://www.csis.org/analysis/russias-massed-strikes-strategy-coercion-salvo) (2025): descriptive tracking of salvos, with an average of 8.2 days between major salvos in 2025.
3. Hukovych et al., [*Predicting Missile and Drone Destruction*](https://hukovychb.github.io/media/docs/Predicting-Missile-and-Drone-Destruction.pdf) (2025): weather at one Kyiv station vs interception rates, at national level only.
4. [Institute for Science and International Security](https://isis-online.org) and the [Kyiv Dialogue Ukraine Air War Monitor](https://kyiv-dialogue.org): monthly counts of launched and intercepted drones.
5. P. Ivaniuk, [*Massive Missile Attacks on Ukraine*](https://www.kaggle.com/datasets/piterfm/massive-missile-attacks-on-ukraine) (Kaggle): a manually curated attack table based on Air Force reports.
