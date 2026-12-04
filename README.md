# Precision Crop Daily Irrigation Data Pipeline
## Background
Agriculture is a major land use in Sumedang: about 20.2% of the regency's total area (155,872 ha) is used as agricultural field. However, farmers need to deal with drought issue over years. In 2023, severe drought and widespread crop failure hit 804 ha in Ujungjaya Village. In 2024, repeated drought during the dry season affected more than 3,400 ha in Ujungjaya and Tomo Village. In 2025, drought struck around 150 ha of active farmland in Sarimekar and Banjarwangi. The situation is made worse by climate change and by competition for water between different sectors, so every liter of irrigation water matters.

Despite this, farmers mostly irrigate by habit rather than by what the crop needs today. Too little water causes water stress, which leads to stunted growth or wilted plants and lower yield. Too much water saturates the soil and can cause root disease and lower yield while also wasting water and washing nutrients away as run-off. Fixed irrigation schedules fail for three main reasons:

* Rainfall is ignored
* Growth stage is ignored : a crop's water demand (Kc) changes from early growth to harvest, but the irrigation amount stays the same
* Water stress is detected late

## Solution
This project automates the data pipeline every morning at 06:00 WIB (Asia/Jakarta):

1. Reads the latest field & planting records maintained by the farm team in Google Sheets
2. Pulls weather and soil data for each active field's coordinates from the Open-Meteo API
3. Loads the raw data into BigQuery (bronze) and transforms it with dbt into clean (silver) and analytics-ready (gold) models
4. Calculates the net crop water requirement with the Blaney-Criddle method
5. Sends an irrigation recommendation to a Telegram group for farmers and sends success/failure alerts to a separate Telegram bot for the data team

## Data Pipeline Architecture
<img width="1539" height="838" alt="Data Pipeline-Page-2 drawio" src="https://github.com/user-attachments/assets/ac80442f-5c01-4a86-b44a-b4542bd815c2" />

## Tech Stack
| Layer | Tool | Why |
|---|---|---|
| Orchestration | **Apache Airflow 2.8.1**| task dependencies, scheduling|
| Extraction & loading | **Python 3.12**  | commonly used language for data ingestion from API |
| Data warehouse | **Google BigQuery**  | serverless datawarehouse |
| Transformation | **dbt**  | SQL-based modelling, tests, documentation, lineage |
| Notification | **Telegram Bot API** | easily to be accessed by farmers |
| Visualisation | **Metabase** |- |
| Containerisation | **Docker Compose** | reproducible local environment |
| Package management | **uv** | reproducible Python dependency management |

## Repo Structure
```
crop-weather-pipeline/
├── dags/
│   ├── setup_initial_dag.py        # one-time setup (crop master, dbt deps/seed, static dimensions)
│   └── daily_irrigation_dag.py     # daily pipeline (06:00 WIB)
├── src/
│   ├── extract/
│   │   ├── extract_gsheet.py       # Google Sheets → data/field_raw.parquet
│   │   └── extract_weather.py      # Open-Meteo → data/weather_{daily,hourly}_raw.parquet
│   ├── load/
│   │   └── load_to_bq.py           # CSV/Parquet → BigQuery bronze
│   └── notification/
│       └── send_notification.py    # Telegram messages, notification log, Airflow callbacks
├── dbt_project/
│   ├── models/
│   │   ├── sources.yml             # bronze sources
│   │   ├── silver/                 # cleaned & standardised models
│   │   └── gold/                   # star schema (dimensions + fact)
│   ├── seeds/
│   │   └── ref_blaney_criddle_p.csv  # daylight percentage (p) by latitude and month
│   ├── macros/generate_schema_name.sql
│   └── tests/generic/non_negative.sql
├── data/
│   ├── crop.csv                    # static crop reference (Kc, root depth, depletion fraction)
│   └── field.csv                   # sample field records
├── docker-compose.yaml             # Airflow + Postgres + Metabase
├── pyproject.toml                  # Python dependencies (uv)
└── .env.example                    # required environment variables
```

## Data Sources

| Source | Content | Load pattern |
|---|---|---|
| **Google Sheets** | Field records: coordinates (bounding box), area, crop, planting date, growth stage, harvest date, `updated_at` | Full load every day (`WRITE_TRUNCATE`) into `bronze.stg_field` |
| **Open-Meteo API** | **Daily:** max/min/mean temperature, precipitation sum, daylight duration. **Hourly:** soil temperature (6 cm), soil moisture (3–9 cm and 9–27 cm) | Daily incremental, partitioned by date (`WRITE_APPEND` with partition overwrite) |
| **`data/crop.csv`** | Crop reference: crop coefficients (Kc initial/mid/end), root depth, depletion fraction | One-time load into `bronze.stg_crop` |
| **`ref_blaney_criddle_p.csv`** (dbt seed) | Mean daily percentage of annual daylight hours (p) by latitude and month | Loaded once as a dbt seed |

## Data Modelling
<img width="458" height="709" alt="image" src="https://github.com/user-attachments/assets/851b9b2f-453b-415d-9f77-ae07009d48fc" />

### Bronze — raw

Raw data: `stg_crop`, `stg_field`, `stg_weather_daily`, `stg_weather_hourly`.

### Silver — cleaned & standardised

| Model | Description |
|---|---|
| `silver_crop` | Trimmed/lower-cased crop attributes, typed, deduplicated by crop id |
| `snap_field` | History of field records built from `updated_at` (valid-from / valid-to), so changes in crop or growth stage are never lost |
| `silver_field` | Current version of each field: standardised growth stage (`initial` / `mid` / `late`), robust date parsing (`dd/mm/yyyy` and `yyyy-mm-dd`) |
| `silver_daily_weather` | Daily weather joined with hourly soil data aggregated to daily averages; deduplicated by latest `ingested_at`; negative precipitation clamped to 0; partitioned by `period` |

### Gold — star schema

```
                 dim_date
                    │
dim_field ──── fact_daily_irrigation ──── dim_crop
                    │
               dim_planting
```

| Model | Grain | Notes |
|---|---|---|
| `dim_field` | one row per field | coordinates, area, `active` / `non-active` status |
| `dim_crop` | one row per crop | Kc values, root depth, depletion fraction |
| `dim_planting` | one row per field × crop × planting date | `planting_id = FIELD_CROP_YYYYMMDD` |
| `dim_date` | one row per day | calendar attributes, from the earliest planting date to today + 30 days |
| `fact_daily_irrigation` | one row per planting per day | weather, soil moisture, ET₀, ETc, net irrigation need (mm), volume (liters), pump duration (minutes); partitioned by `period` |

## Orchestration

Two Airflow DAGs (timezone `Asia/Jakarta`):

### `setup_initial_irrigation_pipeline` — manual, run once

```
load_static_crop ─┐
                  ├─► build_static_dimensions
dbt_deps_and_seed ┘
```

Loads the static crop table, installs dbt packages, loads the seed, and builds `dim_date`, `silver_crop` and `dim_crop`.

### `daily_irrigation_pipeline` — every day at 06:00 WIB

```
extract_gsheet ─► load_daily_field ─► build_silver_field ─► extract_daily_weather
        ─► load_daily_weather ─► dbt_build_daily ─► send_irrigation_notification
```

## Getting Started

### Prerequisites

- Docker & Docker Compose
- [uv](https://docs.astral.sh/uv/) and Python 3.12 (only needed for local development)
- A Google Cloud project with BigQuery enabled and a **service account** that has BigQuery access and read access to the Google Sheet
- Two Telegram bots (farmer bot and alert bot) and their chat IDs
- A Google Sheet containing the field records

### 1. Clone the repository

```bash
git clone https://github.com/dindararas/crop-weather-pipeline.git
cd crop-weather-pipeline
```

### 2. Configure environment variables

```bash
cp .env.example .env
```

| Variable | Description |
|---|---|
| `GCP_PROJECT_ID` | Google Cloud project ID |
| `GSHEET_ID` / `GSHEET_URL` / `GSHEET_SHEET_NAME` | Google Sheet that stores field records |
| `FARMER_TELEGRAM_BOT_TOKEN` / `FARMER_TELEGRAM_CHAT_ID` | Bot and chat for farmer recommendations |
| `ALERT_TELEGRAM_BOT_TOKEN` / `ALERT_TELEGRAM_CHAT_ID` | Bot and chat for pipeline alerts |

### 3. Add GCP credentials

Place your service account key in the project root as `gcp_key.json` (it is git-ignored and mounted read-only into the containers). Share the Google Sheet with the service account's email.

### 4. Prepare BigQuery and dbt

- Make sure the `bronze` dataset exists in your project (location `asia-southeast2`); dbt creates `silver` and `gold` itself.
- Update `dbt_project/profiles.yml` so `project` and `location` match your own GCP project.

### 5. Prepare the Google Sheet

The sheet needs these columns:

| field_id | south | west | north | east | area_m2 | crop | planting_date | growth_stage | harvest_date | updated_at |
|---|---|---|---|---|---|---|---|---|---|---|

See `data/field.csv` for sample rows. Crop names must match `crop_name` in `data/crop.csv`; growth stage is `initial`, `mid` or `late`; leave `harvest_date` empty while the crop is still growing.

### 6. Start the stack

```bash
docker compose up -d
```

| Service | URL | Default login |
|---|---|---|
| Airflow | http://localhost:8080 | `airflow` / `airflow` |
| Metabase | http://localhost:3000 | set up on first visit |

> 🔐 The default credentials and the Fernet key in `docker-compose.yaml` are for local development only. Change them before any shared or production deployment.

### 7. Run the pipeline

1. In the Airflow UI, enable and trigger **`setup_initial_irrigation_pipeline`** once.
2. Enable **`daily_irrigation_pipeline`**. It will run every day at 06:00 WIB, or you can trigger it manually to test.

### Running dbt manually (optional)

```bash
uv sync
cd dbt_project
dbt deps --profiles-dir .
dbt seed  --profiles-dir .
dbt build --profiles-dir .
```

### Backfilling weather data

```bash
python src/extract/extract_weather.py --start-date 2026-10-01 --end-date 2026-10-31
python src/load/load_to_bq.py
```
