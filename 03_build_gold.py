# Databricks notebook source
import uuid

run_id = str(uuid.uuid4())

# 1. Dimension: dim_city (Grain: 1 row per unique monitored city)
spark.sql("""
CREATE OR REPLACE TABLE workspace.gold.dim_city AS
SELECT DISTINCT
    city_id,
    city_name,
    country,
    region_zone,
    latitude,
    longitude
FROM workspace.silver.weather_cleaned
""")

# 2. Dimension: dim_date (Grain: 1 row per calendar date)
spark.sql("""
CREATE OR REPLACE TABLE workspace.gold.dim_date AS
SELECT DISTINCT
    CAST(date_format(observation_date, 'yyyyMMdd') AS INT) AS date_key,
    observation_date AS full_date,
    year(observation_date) AS year,
    month(observation_date) AS month,
    date_format(observation_date, 'MMMM') AS month_name,
    day(observation_date) AS day_of_month,
    date_format(observation_date, 'EEEE') AS day_name,
    CASE WHEN dayofweek(observation_date) IN (1, 7) THEN TRUE ELSE FALSE END AS is_weekend
FROM workspace.silver.weather_cleaned
""")

# 3. Dimension: dim_weather_code (Grain: 1 row per WMO weather code)
spark.sql("""
CREATE OR REPLACE TABLE workspace.gold.dim_weather_code AS
SELECT * FROM VALUES
    (0,  'Clear sky',             'Clear'),
    (1,  'Mainly clear',          'Clear'),
    (2,  'Partly cloudy',         'Cloudy'),
    (3,  'Overcast',              'Cloudy'),
    (45, 'Fog',                   'Fog'),
    (48, 'Depositing rime fog',   'Fog'),
    (51, 'Light drizzle',         'Precipitation'),
    (53, 'Moderate drizzle',      'Precipitation'),
    (55, 'Dense drizzle',         'Precipitation'),
    (61, 'Slight rain',           'Precipitation'),
    (63, 'Moderate rain',         'Precipitation'),
    (65, 'Heavy rain',            'Precipitation'),
    (71, 'Slight snow fall',      'Snow'),
    (73, 'Moderate snow fall',    'Snow'),
    (75, 'Heavy snow fall',       'Snow'),
    (80, 'Slight rain showers',   'Precipitation'),
    (81, 'Moderate rain showers', 'Precipitation'),
    (82, 'Violent rain showers',  'Precipitation'),
    (95, 'Thunderstorm',          'Severe'),
    (-1, 'Unknown',               'Unknown')
AS t(weather_code, weather_description, weather_category)
""")

# 4. Fact Table: fact_weather_daily_summary (Grain: 1 row per city per date)
spark.sql("""
CREATE TABLE IF NOT EXISTS workspace.gold.fact_weather_daily_summary (
    city_id STRING,
    date_key INT,
    observation_date DATE,
    dominant_weather_code INT,
    hourly_observations_count BIGINT,
    avg_temperature_c DOUBLE,
    min_temperature_c DOUBLE,
    max_temperature_c DOUBLE,
    temp_diurnal_range_c DOUBLE,
    avg_humidity_pct DOUBLE,
    total_precipitation_mm DOUBLE,
    max_wind_speed_kmh DOUBLE,
    avg_surface_pressure_hpa DOUBLE,
    updated_at TIMESTAMP
) USING DELTA
""")

spark.sql("""
WITH daily_agg AS (
    SELECT
        city_id,
        CAST(date_format(observation_date, 'yyyyMMdd') AS INT) AS date_key,
        observation_date,
        FIRST(weather_code) AS dominant_weather_code,
        COUNT(*) AS hourly_observations_count,
        ROUND(AVG(temperature_c), 2) AS avg_temperature_c,
        ROUND(MIN(temperature_c), 2) AS min_temperature_c,
        ROUND(MAX(temperature_c), 2) AS max_temperature_c,
        ROUND(MAX(temperature_c) - MIN(temperature_c), 2) AS temp_diurnal_range_c,
        ROUND(AVG(humidity_pct), 2) AS avg_humidity_pct,
        ROUND(SUM(precipitation_mm), 2) AS total_precipitation_mm,
        ROUND(MAX(wind_speed_kmh), 2) AS max_wind_speed_kmh,
        ROUND(AVG(surface_pressure_hpa), 2) AS avg_surface_pressure_hpa,
        current_timestamp() AS updated_at
    FROM workspace.silver.weather_cleaned
    GROUP BY city_id, observation_date
)
MERGE INTO workspace.gold.fact_weather_daily_summary AS tgt
USING daily_agg AS src
ON tgt.city_id = src.city_id AND tgt.date_key = src.date_key
WHEN MATCHED THEN UPDATE SET *
WHEN NOT MATCHED THEN INSERT *
""")

gold_count = spark.table("workspace.gold.fact_weather_daily_summary").count()

spark.sql(f"""
    INSERT INTO workspace.audit.pipeline_run_logs VALUES (
        '{run_id}', '03_build_gold', 'SUCCESS',
        {gold_count}, {gold_count}, 0,
        'Star schema updated: dim_city, dim_date, dim_weather_code, fact_weather_daily_summary', current_timestamp()
    )
""")

print(f"✅ Gold Star Schema complete! Total fact rows: {gold_count}")

# COMMAND ----------

