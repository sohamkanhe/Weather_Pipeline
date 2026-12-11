# Databricks notebook source
# MAGIC %sql
# MAGIC CREATE SCHEMA IF NOT EXISTS workspace.bronze;
# MAGIC CREATE SCHEMA IF NOT EXISTS workspace.silver;
# MAGIC CREATE SCHEMA IF NOT EXISTS workspace.gold;
# MAGIC CREATE SCHEMA IF NOT EXISTS workspace.audit;
# MAGIC
# MAGIC CREATE TABLE IF NOT EXISTS workspace.audit.pipeline_watermark (
# MAGIC     pipeline_name STRING,
# MAGIC     last_ingested_date DATE,
# MAGIC     updated_at TIMESTAMP
# MAGIC ) USING DELTA;
# MAGIC
# MAGIC CREATE TABLE IF NOT EXISTS workspace.audit.pipeline_run_logs (
# MAGIC     run_id STRING,
# MAGIC     step_name STRING,
# MAGIC     status STRING,
# MAGIC     rows_read BIGINT,
# MAGIC     rows_written BIGINT,
# MAGIC     rows_rejected BIGINT,
# MAGIC     notes STRING,
# MAGIC     logged_at TIMESTAMP
# MAGIC ) USING DELTA;
# MAGIC
# MAGIC CREATE TABLE IF NOT EXISTS workspace.bronze.weather_raw (
# MAGIC     city_id STRING,
# MAGIC     city_name STRING,
# MAGIC     country STRING,
# MAGIC     region_zone STRING,
# MAGIC     latitude DOUBLE,
# MAGIC     longitude DOUBLE,
# MAGIC     timezone STRING,
# MAGIC     raw_hourly_json STRING,
# MAGIC     batch_start_date DATE,
# MAGIC     batch_end_date DATE,
# MAGIC     ingestion_timestamp TIMESTAMP,
# MAGIC     run_id STRING
# MAGIC ) USING DELTA;

# COMMAND ----------

import json
import time
import uuid
from datetime import datetime, timedelta, timezone
import requests
from requests.adapters import HTTPAdapter
from urllib3.util.retry import Retry
from pyspark.sql.types import StructType, StructField, StringType, DoubleType, DateType, TimestampType

PIPELINE_NAME = "open_meteo_weather_pipeline"
BASE_URL = "https://api.open-meteo.com/v1/forecast"
PAGE_SIZE = 4  # Paginates 12 cities into 3 API requests of 4 cities each
run_id = str(uuid.uuid4())
run_ts = datetime.now(timezone.utc)
today_utc = run_ts.date()

CITIES = [
    {"city_id": "IN-PNQ", "city_name": "Pune",          "country": "India",     "region_zone": "South Asia",     "lat": 18.5204, "lon": 73.8567},
    {"city_id": "IN-BOM", "city_name": "Mumbai",        "country": "India",     "region_zone": "South Asia",     "lat": 19.0760, "lon": 72.8777},
    {"city_id": "IN-BLR", "city_name": "Bengaluru",     "country": "India",     "region_zone": "South Asia",     "lat": 12.9716, "lon": 77.5946},
    {"city_id": "IN-DEL", "city_name": "New Delhi",     "country": "India",     "region_zone": "South Asia",     "lat": 28.6139, "lon": 77.2090},
    {"city_id": "GB-LON", "city_name": "London",        "country": "UK",        "region_zone": "Europe",         "lat": 51.5072, "lon": -0.1276},
    {"city_id": "DE-BER", "city_name": "Berlin",        "country": "Germany",   "region_zone": "Europe",         "lat": 52.5200, "lon": 13.4050},
    {"city_id": "JP-TYO", "city_name": "Tokyo",         "country": "Japan",     "region_zone": "East Asia",      "lat": 35.6762, "lon": 139.6503},
    {"city_id": "SG-SIN", "city_name": "Singapore",     "country": "Singapore", "region_zone": "Southeast Asia", "lat": 1.3521,  "lon": 103.8198},
    {"city_id": "US-NYC", "city_name": "New York",      "country": "USA",       "region_zone": "North America",  "lat": 40.7128, "lon": -74.0060},
    {"city_id": "US-SFO", "city_name": "San Francisco", "country": "USA",       "region_zone": "North America",  "lat": 37.7749, "lon": -122.4194},
    {"city_id": "AU-SYD", "city_name": "Sydney",        "country": "Australia", "region_zone": "Oceania",        "lat": -33.8688,"lon": 151.2093},
    {"city_id": "AE-DXB", "city_name": "Dubai",         "country": "UAE",       "region_zone": "Middle East",    "lat": 25.2048, "lon": 55.2708},
]

# 1. HTTP session with exponential backoff for rate limits (429) & transient server errors
session = requests.Session()
retries = Retry(total=4, backoff_factor=1.5, status_forcelist=[429, 500, 502, 503, 504], allowed_methods=["GET"])
session.mount("https://", HTTPAdapter(max_retries=retries))

# 2. Read incremental watermark (initial load fetches past 10 days)
wm_rows = spark.sql(f"""
    SELECT last_ingested_date
    FROM workspace.audit.pipeline_watermark
    WHERE pipeline_name = '{PIPELINE_NAME}'
""").collect()

if wm_rows and wm_rows[0]["last_ingested_date"]:
    start_date = wm_rows[0]["last_ingested_date"]
else:
    start_date = today_utc - timedelta(days=10)

end_date = today_utc
print(f"Incremental ingestion window: {start_date} -> {end_date}")

# 3. Paginate API requests in chunks of PAGE_SIZE
raw_rows = []
for page_idx in range(0, len(CITIES), PAGE_SIZE):
    batch = CITIES[page_idx : page_idx + PAGE_SIZE]
    params = {
        "latitude": ",".join(str(c["lat"]) for c in batch),
        "longitude": ",".join(str(c["lon"]) for c in batch),
        "hourly": "temperature_2m,relative_humidity_2m,precipitation,wind_speed_10m,surface_pressure,weather_code",
        "start_date": start_date.isoformat(),
        "end_date": end_date.isoformat(),
        "timezone": "UTC"
    }
    resp = session.get(BASE_URL, params=params, timeout=20)
    resp.raise_for_status()
    payload = resp.json()
    results = payload if isinstance(payload, list) else [payload]

    for city_meta, loc_data in zip(batch, results):
        raw_rows.append((
            city_meta["city_id"],
            city_meta["city_name"],
            city_meta["country"],
            city_meta["region_zone"],
            float(city_meta["lat"]),
            float(city_meta["lon"]),
            loc_data.get("timezone", "UTC"),
            json.dumps(loc_data.get("hourly", {})),
            start_date,
            end_date,
            run_ts,
            run_id
        ))
    print(f"Page {(page_idx // PAGE_SIZE) + 1}: fetched {len(batch)} cities")
    time.sleep(0.25)

# 4. Write raw records to Bronze (append-only)
bronze_schema = StructType([
    StructField("city_id", StringType(), True),
    StructField("city_name", StringType(), True),
    StructField("country", StringType(), True),
    StructField("region_zone", StringType(), True),
    StructField("latitude", DoubleType(), True),
    StructField("longitude", DoubleType(), True),
    StructField("timezone", StringType(), True),
    StructField("raw_hourly_json", StringType(), True),
    StructField("batch_start_date", DateType(), True),
    StructField("batch_end_date", DateType(), True),
    StructField("ingestion_timestamp", TimestampType(), True),
    StructField("run_id", StringType(), True),
])

bronze_df = spark.createDataFrame(raw_rows, schema=bronze_schema)
bronze_df.write.format("delta").mode("append").saveAsTable("workspace.bronze.weather_raw")

# 5. Update Watermark & Audit Log
spark.sql(f"""
    MERGE INTO workspace.audit.pipeline_watermark AS tgt
    USING (SELECT '{PIPELINE_NAME}' AS pipeline_name, DATE '{end_date.isoformat()}' AS last_ingested_date, current_timestamp() AS updated_at) AS src
    ON tgt.pipeline_name = src.pipeline_name
    WHEN MATCHED THEN UPDATE SET tgt.last_ingested_date = src.last_ingested_date, tgt.updated_at = src.updated_at
    WHEN NOT MATCHED THEN INSERT *
""")

spark.sql(f"""
    INSERT INTO workspace.audit.pipeline_run_logs VALUES (
        '{run_id}', '01_ingest_bronze', 'SUCCESS',
        {len(raw_rows)}, {len(raw_rows)}, 0,
        'Window {start_date} to {end_date} across {len(CITIES)} cities', current_timestamp()
    )
""")

print(f"✅ Bronze ingestion complete: {len(raw_rows)} city payloads written.")