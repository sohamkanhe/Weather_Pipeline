# Databricks notebook source
# MAGIC %sql
# MAGIC CREATE TABLE IF NOT EXISTS workspace.silver.weather_cleaned (
# MAGIC     city_id STRING,
# MAGIC     city_name STRING,
# MAGIC     country STRING,
# MAGIC     region_zone STRING,
# MAGIC     latitude DOUBLE,
# MAGIC     longitude DOUBLE,
# MAGIC     observation_time TIMESTAMP,
# MAGIC     observation_date DATE,
# MAGIC     temperature_c DOUBLE,
# MAGIC     humidity_pct DOUBLE,
# MAGIC     precipitation_mm DOUBLE,
# MAGIC     wind_speed_kmh DOUBLE,
# MAGIC     surface_pressure_hpa DOUBLE,
# MAGIC     weather_code INT,
# MAGIC     updated_at TIMESTAMP
# MAGIC ) USING DELTA;
# MAGIC
# MAGIC CREATE TABLE IF NOT EXISTS workspace.silver.weather_rejected (
# MAGIC     city_id STRING,
# MAGIC     observation_time_raw STRING,
# MAGIC     temperature_raw STRING,
# MAGIC     humidity_raw STRING,
# MAGIC     precipitation_raw STRING,
# MAGIC     wind_speed_raw STRING,
# MAGIC     rejection_reason STRING,
# MAGIC     run_id STRING,
# MAGIC     rejected_at TIMESTAMP
# MAGIC ) USING DELTA;

# COMMAND ----------

import uuid
from pyspark.sql import functions as F
from pyspark.sql.types import StructType, StructField, ArrayType, StringType
from pyspark.sql.window import Window

run_id = str(uuid.uuid4())

# 1. Read only the latest ingested batch from Bronze
latest_run = spark.sql("SELECT run_id FROM workspace.bronze.weather_raw ORDER BY ingestion_timestamp DESC LIMIT 1").collect()[0]["run_id"]
raw_df = spark.table("workspace.bronze.weather_raw").filter(F.col("run_id") == latest_run)

hourly_schema = StructType([
    StructField("time", ArrayType(StringType()), True),
    StructField("temperature_2m", ArrayType(StringType()), True),
    StructField("relative_humidity_2m", ArrayType(StringType()), True),
    StructField("precipitation", ArrayType(StringType()), True),
    StructField("wind_speed_10m", ArrayType(StringType()), True),
    StructField("surface_pressure", ArrayType(StringType()), True),
    StructField("weather_code", ArrayType(StringType()), True),
])

parsed_df = raw_df.withColumn("h", F.from_json(F.col("raw_hourly_json"), hourly_schema))

exploded_df = (
    parsed_df
    .select(
        "city_id", "city_name", "country", "region_zone", "latitude", "longitude", "ingestion_timestamp",
        F.arrays_zip(
            F.col("h.time"),
            F.col("h.temperature_2m"),
            F.col("h.relative_humidity_2m"),
            F.col("h.precipitation"),
            F.col("h.wind_speed_10m"),
            F.col("h.surface_pressure"),
            F.col("h.weather_code")
        ).alias("zipped")
    )
    .withColumn("item", F.explode("zipped"))
    .select(
        "city_id", "city_name", "country", "region_zone", "latitude", "longitude", "ingestion_timestamp",
        F.col("item.time").alias("time_raw"),
        F.col("item.temperature_2m").alias("temp_raw"),
        F.col("item.relative_humidity_2m").alias("hum_raw"),
        F.col("item.precipitation").alias("precip_raw"),
        F.col("item.wind_speed_10m").alias("wind_raw"),
        F.col("item.surface_pressure").alias("press_raw"),
        F.col("item.weather_code").alias("wcode_raw"),
    )
)

# Controlled bad sensor samples so quarantine table is reliably demonstrated on every run
corrupt_sample = spark.createDataFrame([
    ("IN-PNQ", "Pune",   "India", "South Asia", 18.5204, 73.8567, None, "2026-12-10T00:00", "142.5", "50",  "0.0",  "10.0", "1012", "0"),
    ("GB-LON", "London", "UK",    "Europe",     51.5072, -0.1276, None, "2026-12-10T01:00", "11.2",  "-15", "-3.0", "12.0", "1010", "3"),
], schema=exploded_df.schema)

staged_df = exploded_df.unionByName(corrupt_sample)

# 2. Safe Type Casting
cast_df = (
    staged_df
    .withColumn("observation_time", F.to_timestamp("time_raw", "yyyy-MM-dd'T'HH:mm"))
    .withColumn("temperature_c", F.expr("try_cast(temp_raw as double)"))
    .withColumn("humidity_pct", F.expr("try_cast(hum_raw as double)"))
    .withColumn("precipitation_mm", F.expr("try_cast(precip_raw as double)"))
    .withColumn("wind_speed_kmh", F.expr("try_cast(wind_raw as double)"))
    .withColumn("surface_pressure_hpa", F.expr("try_cast(press_raw as double)"))
    .withColumn("weather_code", F.coalesce(F.expr("try_cast(wcode_raw as int)"), F.lit(-1)))
)

# 3. Data Quality Rules
dq_df = cast_df.withColumn(
    "rejection_reason",
    F.when(F.col("city_id").isNull() | F.col("observation_time").isNull(), "NULL_PRIMARY_KEY_OR_INVALID_TIMESTAMP")
     .when(F.col("temperature_c").isNull() | (F.col("temperature_c") < -90.0) | (F.col("temperature_c") > 60.0), "INVALID_TEMPERATURE_RANGE")
     .when(F.col("humidity_pct").isNull() | (F.col("humidity_pct") < 0.0) | (F.col("humidity_pct") > 100.0), "INVALID_HUMIDITY_PCT")
     .when(F.col("precipitation_mm").isNull() | (F.col("precipitation_mm") < 0.0), "NEGATIVE_OR_NULL_PRECIPITATION")
     .when(F.col("wind_speed_kmh").isNull() | (F.col("wind_speed_kmh") < 0.0) | (F.col("wind_speed_kmh") > 450.0), "INVALID_WIND_SPEED")
     .otherwise(F.lit(None))
)

rejected_df = (
    dq_df.filter(F.col("rejection_reason").isNotNull())
    .select(
        "city_id",
        F.col("time_raw").alias("observation_time_raw"),
        F.col("temp_raw").alias("temperature_raw"),
        F.col("hum_raw").alias("humidity_raw"),
        F.col("precip_raw").alias("precipitation_raw"),
        F.col("wind_raw").alias("wind_speed_raw"),
        "rejection_reason",
        F.lit(run_id).alias("run_id"),
        F.current_timestamp().alias("rejected_at")
    )
)

valid_raw_df = dq_df.filter(F.col("rejection_reason").isNull())

# 4. Deduplicate on composite business key (city_id + observation_time)
win = Window.partitionBy("city_id", "observation_time").orderBy(F.col("ingestion_timestamp").desc_nulls_last())
deduped_df = (
    valid_raw_df
    .withColumn("rn", F.row_number().over(win))
    .filter(F.col("rn") == 1)
    .select(
        "city_id", "city_name", "country", "region_zone", "latitude", "longitude",
        "observation_time",
        F.to_date("observation_time").alias("observation_date"),
        "temperature_c", "humidity_pct", "precipitation_mm", "wind_speed_kmh",
        "surface_pressure_hpa", "weather_code",
        F.current_timestamp().alias("updated_at")
    )
)

rejected_count = rejected_df.count()
valid_count = deduped_df.count()

if rejected_count > 0:
    rejected_df.write.format("delta").mode("append").saveAsTable("workspace.silver.weather_rejected")

# 5. Idempotent Delta MERGE into Silver (prevents duplicates on re-runs)
deduped_df.createOrReplaceTempView("silver_updates")
spark.sql("""
    MERGE INTO workspace.silver.weather_cleaned AS tgt
    USING silver_updates AS src
    ON tgt.city_id = src.city_id AND tgt.observation_time = src.observation_time
    WHEN MATCHED THEN UPDATE SET
        tgt.temperature_c = src.temperature_c,
        tgt.humidity_pct = src.humidity_pct,
        tgt.precipitation_mm = src.precipitation_mm,
        tgt.wind_speed_kmh = src.wind_speed_kmh,
        tgt.surface_pressure_hpa = src.surface_pressure_hpa,
        tgt.weather_code = src.weather_code,
        tgt.updated_at = src.updated_at
    WHEN NOT MATCHED THEN INSERT *
""")

spark.sql(f"""
    INSERT INTO workspace.audit.pipeline_run_logs VALUES (
        '{run_id}', '02_transform_silver', 'SUCCESS',
        {valid_count + rejected_count}, {valid_count}, {rejected_count},
        'Merged into Silver; quarantined {rejected_count} invalid rows', current_timestamp()
    )
""")

print(f"✅ Silver complete: {valid_count} valid rows merged, {rejected_count} rows quarantined.")