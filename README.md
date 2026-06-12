# Urban Mobility: NYC Taxi Data Pipeline

An end-to-end data engineering pipeline that processes 8.6M+ NYC taxi trip records using a modern data stack — batch ingestion, SQL transformations, orchestration, real-time streaming, and a Tableau dashboard.

---

## Architecture

```
┌─────────────┐
│  Raw Data   │  Yellow & Green Taxi Parquet Files (Jan–Mar 2025)
└──────┬──────┘
       │
       ├───────────────────────────────────────────┐
       │                                           │
       ▼ BATCH                                     ▼ STREAMING
┌──────────────┐                          ┌──────────────┐
│  Snowflake   │                          │    Kafka     │
│  (RAW layer) │                          │   Producer   │
└──────┬───────┘                          └──────┬───────┘
       │                                         │
       ▼                                         ▼
┌──────────────┐                          ┌──────────────┐
│     dbt      │                          │    Kafka     │
│ Staging →    │                          │   Consumer   │
│ Intermediate │                          └──────┬───────┘
│ → Marts      │                                 │
└──────┬───────┘                                 ▼
       │                                  ┌──────────────┐
       ▼                                  │  Snowflake   │
┌──────────────┐                          │  (STREAMING) │
│   Airflow    │                          └──────────────┘
│ Orchestration│
└──────┬───────┘
       │
       ▼
┌──────────────┐
│   Tableau    │
│  Dashboards  │
└──────────────┘
```

## Tech Stack

| Layer | Tool |
|---|---|
| Data Warehouse | Snowflake |
| Transformation | dbt (staging → intermediate → marts) |
| Orchestration | Apache Airflow (Dockerized) |
| Streaming | Apache Kafka + Zookeeper |
| Visualization | Tableau Desktop |
| Infrastructure | Docker Compose |

---

## Project Structure

```
urban-mobility-nyc-pipeline/
├── airflow/
│   └── dags/
│       ├── nyc_taxi_etl_dag.py           # Local Airflow DAG
│       └── nyc_taxi_etl_dag_docker.py    # Docker Airflow DAG
├── dbt/
│   └── nyc_taxi_pipeline/
│       ├── models/
│       │   ├── staging/                  # Clean, typed source data
│       │   ├── intermediate/             # Unified yellow + green trips
│       │   └── marts/                    # Analytics-ready fact tables
│       ├── macros/                       # Custom dbt macros
│       ├── dbt_project.yml
│       ├── profiles.yml                  # Snowflake connection (reads from env vars)
│       └── packages.yml
├── kafka/
│   ├── producer.py                       # Streams trips to Kafka
│   ├── consumer.py                       # Reads from Kafka, writes to Snowflake
│   └── requirements.txt
├── tableau/
│   ├── NYC Taxi Jan 2025.twb             # Tableau workbook
│   └── Tableau Dashboard.png             # Dashboard screenshot
├── docker-compose.yaml                   # Airflow + Kafka + Zookeeper
├── Dockerfile                            # Airflow image with dbt installed
└── .gitignore
```

---

## Setup

### Prerequisites
- Docker Desktop
- Snowflake account
- Python 3.11
- Tableau Desktop (optional, for visualization)

### 1. Clone this repo
```bash
git clone https://github.com/vamsiy2001/urban-mobility-nyc-pipeline.git
cd urban-mobility-nyc-pipeline
```

### 2. Download the data

Get the NYC Taxi parquet files from: https://www.nyc.gov/site/tlc/about/tlc-trip-record-data.page

Files used in this project (Jan–Mar 2025):
- `yellow_tripdata_2025-01.parquet` through `yellow_tripdata_2025-03.parquet`
- `green_tripdata_2025-01.parquet` through `green_tripdata_2025-03.parquet`

### 3. Set up Snowflake

Create the database and schemas:
```sql
CREATE DATABASE NYC_TAXI;
USE DATABASE NYC_TAXI;

CREATE SCHEMA RAW;
CREATE SCHEMA STAGING;
CREATE SCHEMA INTERMEDIATE;
CREATE SCHEMA MARTS;
CREATE SCHEMA STREAMING;

CREATE FILE FORMAT PARQUET_FORMAT TYPE = PARQUET COMPRESSION = SNAPPY;
CREATE STAGE TAXI_STAGE FILE_FORMAT = PARQUET_FORMAT;
```

Upload parquet files to `TAXI_STAGE` via the Snowflake UI, then load:
```sql
USE SCHEMA RAW;

CREATE TABLE YELLOW_TAXI USING TEMPLATE (
    SELECT ARRAY_AGG(OBJECT_CONSTRUCT(*))
    FROM TABLE(INFER_SCHEMA(
        LOCATION=>'@PUBLIC.TAXI_STAGE/yellow_tripdata_2025-01.parquet',
        FILE_FORMAT=>'PUBLIC.PARQUET_FORMAT'
    ))
);

CREATE TABLE GREEN_TAXI USING TEMPLATE (
    SELECT ARRAY_AGG(OBJECT_CONSTRUCT(*))
    FROM TABLE(INFER_SCHEMA(
        LOCATION=>'@PUBLIC.TAXI_STAGE/green_tripdata_2025-01.parquet',
        FILE_FORMAT=>'PUBLIC.PARQUET_FORMAT'
    ))
);

-- Load all files (repeat for each month)
COPY INTO YELLOW_TAXI FROM @PUBLIC.TAXI_STAGE/yellow_tripdata_2025-01.parquet
  FILE_FORMAT = PUBLIC.PARQUET_FORMAT MATCH_BY_COLUMN_NAME = CASE_INSENSITIVE;

COPY INTO GREEN_TAXI FROM @PUBLIC.TAXI_STAGE/green_tripdata_2025-01.parquet
  FILE_FORMAT = PUBLIC.PARQUET_FORMAT MATCH_BY_COLUMN_NAME = CASE_INSENSITIVE;
```

### 4. Set up dbt

```bash
conda create -n dbt-env python=3.11 && conda activate dbt-env
pip install dbt-snowflake

export SNOWFLAKE_ACCOUNT='your_account_identifier'
export SNOWFLAKE_USER='your_username'
export SNOWFLAKE_PASSWORD='your_password'
export SNOWFLAKE_DATABASE='NYC_TAXI'
export SNOWFLAKE_WAREHOUSE='COMPUTE_WH'
export SNOWFLAKE_ROLE='ACCOUNTADMIN'

cd dbt/nyc_taxi_pipeline
dbt deps
dbt run --full-refresh   # first run: loads all data
dbt run                  # subsequent runs: incremental only
dbt test
```

### 5. Set up Airflow (Docker)

Edit the `SNOWFLAKE_*` environment variables in `docker-compose.yaml`, then:

```bash
conda create -n airflow-env python=3.11 && conda activate airflow-env
docker compose build
docker compose up airflow-init
docker compose up -d
```

Airflow UI: http://localhost:8082 (user: `airflow`, password: `airflow`)

The Docker DAG (`nyc_taxi_etl_dag_docker.py`) runs `dbt run` and `dbt test` on a daily schedule.

### 6. Set up Kafka streaming

```bash
conda create -n kafka-env python=3.11 && conda activate kafka-env
cd kafka && pip install -r requirements.txt

# Create the topic (one time)
docker exec <kafka-container-name> kafka-topics --create \
  --topic taxi-trips --bootstrap-server localhost:9092 \
  --partitions 1 --replication-factor 1
```

**Terminal 1 — Producer:**
```bash
conda activate kafka-env
python kafka/producer.py ~/Downloads/yellow_tripdata_2025-01.parquet
```

**Terminal 2 — Consumer:**
```bash
conda activate kafka-env
export SNOWFLAKE_ACCOUNT='...'
export SNOWFLAKE_USER='...'
export SNOWFLAKE_PASSWORD='...'
python kafka/consumer.py
```

The consumer reads from the `taxi-trips` topic and inserts rows into `STREAMING.YELLOW_TAXI_STREAMING` in real time.

---

## dbt Models

### Staging
Cleans and casts raw Snowflake data. Incremental — only processes rows newer than the last run.
- `stg_yellow_taxi.sql`
- `stg_green_taxi.sql`

### Intermediate
- `int_all_trips_unified.sql` — combines yellow and green taxi data, adds `trip_duration_minutes`, `revenue_per_mile`, and a `data_quality_flag`:

| Flag | Meaning |
|---|---|
| `normal` | Clean trip |
| `short_high_fare` | Trip < 0.1 mi with fare > $20 (airport, tolls) |
| `high_rpm_outlier` | Revenue per mile > $100 (meter error) |
| `low_rpm_outlier` | Revenue per mile < $1 (long-distance anomaly) |
| `long_suspicious` | Trip > 50 mi and > 5 hours |

### Marts
Analytics-ready aggregates:
- `fct_trips.sql` — grain-level fact table
- `fct_daily_metrics.sql` — daily totals by taxi type
- `fct_hourly_metrics.sql` — hourly demand patterns
- `fct_location_metrics.sql` — pickup/dropoff route analysis
- `fct_payment_analysis.sql` — revenue by payment method

---

## Data Quality

37+ automated dbt tests cover uniqueness, not-null, accepted values, and business logic. Run them with:

```bash
dbt test
```

Check quality flag distribution:
```sql
SELECT
    data_quality_flag,
    COUNT(*) as count,
    ROUND(100.0 * COUNT(*) / SUM(COUNT(*)) OVER (), 2) as pct
FROM NYC_TAXI.INTERMEDIATE.INT_ALL_TRIPS_UNIFIED
GROUP BY 1
ORDER BY 2 DESC;
```

---

## Sample Queries

**Revenue by month and taxi type:**
```sql
SELECT
    DATE_TRUNC('month', pickup_date) as month,
    taxi_type,
    COUNT(*) as trips,
    ROUND(SUM(total_amount), 2) as revenue,
    ROUND(AVG(total_amount), 2) as avg_fare
FROM NYC_TAXI.MARTS.FCT_TRIPS
GROUP BY 1, 2
ORDER BY 1, 2;
```

**Peak hours:**
```sql
SELECT pickup_day_of_week, pickup_hour, COUNT(*) as trips
FROM NYC_TAXI.MARTS.FCT_TRIPS
GROUP BY 1, 2
ORDER BY 3 DESC
LIMIT 20;
```

**Top routes:**
```sql
SELECT
    pickup_location_id,
    dropoff_location_id,
    COUNT(*) as trip_count,
    ROUND(SUM(total_amount), 2) as total_revenue
FROM NYC_TAXI.MARTS.FCT_TRIPS
GROUP BY 1, 2
HAVING COUNT(*) > 100
ORDER BY trip_count DESC
LIMIT 10;
```

**Streaming latency check:**
```sql
SELECT
    COUNT(*) as streaming_records,
    MAX(ingested_at) as latest_ingestion
FROM NYC_TAXI.STREAMING.YELLOW_TAXI_STREAMING;
```

---

## Common Issues

**Port 8080 already in use** — The `docker-compose.yaml` maps Airflow to `8082:8080` by default.

**dbt can't find `profiles.yml`** — Make sure you run dbt from inside `dbt/nyc_taxi_pipeline/` or pass `--profiles-dir .`.

**Kafka `NoBrokersAvailable`** — Wait 15–20 seconds after `docker compose up` before running the producer or consumer.

**Snowflake privileges error** — Use `ACCOUNTADMIN` role or grant `CREATE SCHEMA` on the database to your role.

**Incremental not picking up new data** — If the incremental model misses data, force a full refresh once with `dbt run --full-refresh`.

---

## Key Findings

- Peak demand: 5–6 PM, ~30% above average
- Credit card trips average 18% higher revenue than cash ($27.85 vs $23.52)
- 59% of trips are short (<3 mi), 31% medium, 7% long-haul
- Top corridor: Upper East Side ↔ Midtown

---

## Data Source

NYC Taxi & Limousine Commission (TLC) public trip records: https://www.nyc.gov/site/tlc/about/tlc-trip-record-data.page
