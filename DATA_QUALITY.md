# Data Quality & Quarantine Report

## Overview
All records ingested from the Open-Meteo API pass through automated schema casting and domain validation rules in `02_transform_silver` before entering `workspace.silver.weather_cleaned`. Failing records are isolated in `workspace.silver.weather_rejected` with a `rejection_reason`, `run_id`, and `rejected_at` timestamp so valid data flows uninterrupted while anomalies remain auditable.

## Issues Identified & Handling Strategy

| Issue Category | Description / Observed Anomaly | Detection Rule in Silver | Resolution / Handling |
| :--- | :--- | :--- | :--- |
| **1. Overlapping Incremental Windows (Duplicates)** | Re-running the pipeline within the same day re-fetches overlapping hourly windows from `last_ingested_date` to `today_utc`, creating duplicate `(city_id, observation_time)` records. | `ROW_NUMBER() OVER (PARTITION BY city_id, observation_time ORDER BY ingestion_timestamp DESC)` | Deduplicated intra-batch rows keeping the latest ingestion, followed by an idempotent Delta `MERGE INTO` upsert keyed on `(city_id, observation_time)`. |
| **2. Extreme / Corrupt Temperature Readings** | Sensor glitches or malformed payloads producing physically impossible air temperatures (e.g., `142.5°C` injected test record or nulls). | `temperature_c IS NULL OR temperature_c < -90.0 OR temperature_c > 60.0` | Quarantined to `workspace.silver.weather_rejected` with reason `INVALID_TEMPERATURE_RANGE`. |
| **3. Out-of-Bounds Humidity & Negative Precipitation** | Relative humidity outside `[0%, 100%]` (e.g., `-15%`) or negative rainfall values (`-3.0 mm`). | `humidity_pct < 0 OR humidity_pct > 100` and `precipitation_mm < 0` | Quarantined with reasons `INVALID_HUMIDITY_PCT` and `NEGATIVE_OR_NULL_PRECIPITATION`. |
| **4. Unparseable Numeric Strings / Schema Drift** | API JSON arrays arrive as dynamic types that could contain malformed strings or missing fields. | `try_cast(... AS DOUBLE / INT)` and `to_timestamp(...)` | Safe casting prevents job crashes; unparseable timestamps or null primary keys are caught and routed to quarantine (`NULL_PRIMARY_KEY_OR_INVALID_TIMESTAMP`). |
| **5. Missing / Unknown WMO Weather Codes** | Occasional null or unrecognized WMO weather codes in hourly payloads. | `COALESCE(try_cast(weather_code AS INT), -1)` | Defaulted to `-1` and mapped to `Unknown` in `workspace.gold.dim_weather_code` so inner joins never drop valid temperature observations. |