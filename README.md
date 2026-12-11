# Open-Meteo Global Weather Data Pipeline (Databricks Medallion Architecture)

An end-to-end, incremental data engineering pipeline built on **Databricks (PySpark + Delta Lake + Databricks Workflows)** that ingests hourly meteorological observations from the Open-Meteo REST API across 12 global cities, enforces automated data quality and quarantine rules, and models a **Star Schema** in the Gold layer for analytical SQL reporting.

---

## Architecture Overview

![End-to-End Pipeline Architecture](architecture_diagram.png)

### Data Flow Summary
1. **Ingestion (`01_ingest_bronze.py`):** Queries the Open-Meteo API in paginated batches of 4 cities with exponential backoff retries (`HTTP 429` / `5xx`) and incremental date watermarking (`workspace.audit.pipeline_watermark`). Appends raw JSON payloads to `workspace.bronze.weather_raw`.
2. **Cleaning & Data Quality (`02_transform_silver.py`):** Explodes hourly JSON arrays into atomic city-hour rows, applies safe type casting (`try_cast`), routes invalid/corrupt records to `workspace.silver.weather_rejected` with explicit failure reasons, deduplicates intra-batch records, and performs an idempotent Delta `MERGE INTO` `workspace.silver.weather_cleaned`.
3. **Dimensional Modelling (`03_build_gold.py`):** Rolls up hourly observations into daily city metrics and builds a Star Schema (`fact_weather_daily_summary`, `dim_city`, `dim_date`, and `dim_weather_code`) using Delta `MERGE`.
4. **Orchestration & Observability (Databricks Workflows):** Chains all three notebooks into a scheduled daily DAG (`OpenMeteo_Medallion_Pipeline`) with task-level retries and logs row counts (`rows_read`, `rows_written`, `rows_rejected`) per run into `workspace.audit.pipeline_run_logs`.
5. **SQL Analytics (`queries.sql`):** Provides 5 analytical SQL queries covering regional temperature leaderboards, 3-day rolling moving averages, regional rainfall/wind severity rankings, weekday vs. weekend comparisons, and atmospheric pressure correlations.

---

## Data Source Details

* **API Provider:** [Open-Meteo Forecast & Historical Weather API](https://api.open-meteo.com/v1/forecast) (Public REST API; requires no API keys or secrets).
* **Geographic Coverage:** 12 cities across 6 global regions:
  * **South Asia:** Pune (`IN-PNQ`), Mumbai (`IN-BOM`), Bengaluru (`IN-BLR`), New Delhi (`IN-DEL`)
  * **Europe:** London (`GB-LON`), Berlin (`DE-BER`)
  * **East & Southeast Asia:** Tokyo (`JP-TYO`), Singapore (`SG-SIN`)
  * **North America:** New York (`US-NYC`), San Francisco (`US-SFO`)
  * **Oceania & Middle East:** Sydney (`AU-SYD`), Dubai (`AE-DXB`)
* **Hourly Variables Extracted:** `temperature_2m` (°C), `relative_humidity_2m` (%), `precipitation` (mm), `wind_speed_10m` (km/h), `surface_pressure` (hPa), and `weather_code` (WMO standard integer code).
* **Pagination & Rate-Limit Handling:** Cities are requested in paginated batches (`PAGE_SIZE = 4`) via `requests.Session` configured with `urllib3.util.retry.Retry` (4 retries, `backoff_factor=1.5` on `429, 500, 502, 503, 504`) and polite inter-page pacing.
* **Incremental Strategy:** On initial execution, the pipeline backfills the past 10 days. Subsequent runs read `last_ingested_date` from `workspace.audit.pipeline_watermark`, query only the incremental window up to `today_utc`, and merge into Silver and Gold on natural composite keys so re-runs produce zero duplicate records.

---

## Gold Layer Star Schema & Table Grains

| Table Name | Type | Grain (What 1 Row Represents) | Key Columns |
| :--- | :--- | :--- | :--- |
| **`workspace.gold.fact_weather_daily_summary`** | Fact | **1 row per city per calendar date** (`city_id`, `date_key`) | `city_id` (FK), `date_key` (FK), `dominant_weather_code` (FK), `avg_temperature_c`, `min_temperature_c`, `max_temperature_c`, `temp_diurnal_range_c`, `avg_humidity_pct`, `total_precipitation_mm`, `max_wind_speed_kmh`, `avg_surface_pressure_hpa`, `hourly_observations_count` |
| **`workspace.gold.dim_city`** | Dimension | **1 row per unique monitored city** (`city_id`) | `city_id` (PK), `city_name`, `country`, `region_zone`, `latitude`, `longitude` |
| **`workspace.gold.dim_date`** | Dimension | **1 row per calendar date** (`date_key`) | `date_key` (PK, `YYYYMMDD`), `full_date`, `year`, `month`, `month_name`, `day_of_month`, `day_name`, `is_weekend` |
| **`workspace.gold.dim_weather_code`** | Dimension | **1 row per WMO meteorological condition code** (`weather_code`) | `weather_code` (PK), `weather_description`, `weather_category` |

---

## Setup & Execution Steps

1. **Workspace Setup:** Open **Databricks Free Edition** (Serverless compute) and import `01_ingest_bronze.py`, `02_transform_silver.py`, and `03_build_gold.py` into a workspace folder (e.g., `weather_pipeline`).
2. **Manual Run (Optional):** Run the notebooks sequentially (`01` → `02` → `03`) to initialize schemas (`bronze`, `silver`, `gold`, `audit`), load initial data, and verify incremental idempotency on re-run.
3. **Orchestration (Databricks Workflows):**
   * Create a Job named `OpenMeteo_Medallion_Pipeline` with three chained notebook tasks (`ingest_bronze` → `transform_silver` → `build_gold`).
   * Configure **2 retries** (30-second backoff) per task and attach a daily scheduled trigger.
   * Click **Run now** to execute the full pipeline end-to-end.
4. **SQL Analysis:** Open Databricks **SQL Editor** or a SQL notebook and execute the 5 queries in `queries.sql`.

---

## Design Choices & Assumptions

* **UTC Standardization:** All API timestamps are requested and stored in UTC so daily aggregations across international time zones align consistently.
* **Append-Only Quarantine History:** While `silver.weather_cleaned` and `gold.fact_weather_daily_summary` use Delta `MERGE` upserts to avoid duplicate business records on re-run, `silver.weather_rejected` is intentionally append-only and tagged with `run_id` and `rejected_at` to preserve an immutable audit trail of anomalies.
* **Synthetic Anomaly Injection for Continuous DQ Verification:** Because Open-Meteo's production feed is typically clean, `02_transform_silver.py` injects 2 controlled out-of-range sensor records per run (`temperature = 142.5°C` and `humidity = -15%`) to verify and demonstrate quarantine routing on every execution.
* **Security & Credentials:** No API keys, passwords, or workspace tokens are stored or committed anywhere in this repository.