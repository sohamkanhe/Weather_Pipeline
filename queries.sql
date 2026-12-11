-- Databricks notebook source
-- Query 1: Regional Temperature & Diurnal Swing Leaderboard (Joins Fact + City Dim)
SELECT
    c.region_zone,
    c.city_name,
    c.country,
    ROUND(AVG(f.avg_temperature_c), 2) AS period_avg_temp_c,
    MAX(f.max_temperature_c) AS peak_temp_c,
    MIN(f.min_temperature_c) AS lowest_temp_c,
    ROUND(AVG(f.temp_diurnal_range_c), 2) AS avg_daily_temp_swing_c
FROM workspace.gold.fact_weather_daily_summary f
JOIN workspace.gold.dim_city c ON f.city_id = c.city_id
GROUP BY c.region_zone, c.city_name, c.country
ORDER BY period_avg_temp_c DESC;

-- COMMAND ----------

-- Query 2: 3-Day Rolling Average Temperature & Day-over-Day Temperature Delta (Window Functions)
SELECT
    c.city_name,
    f.observation_date,
    f.avg_temperature_c,
    ROUND(AVG(f.avg_temperature_c) OVER (
        PARTITION BY f.city_id
        ORDER BY f.observation_date
        ROWS BETWEEN 2 PRECEDING AND CURRENT ROW
    ), 2) AS rolling_3day_avg_temp_c,
    ROUND(f.avg_temperature_c - LAG(f.avg_temperature_c) OVER (
        PARTITION BY f.city_id
        ORDER BY f.observation_date
    ), 2) AS temp_change_vs_prev_day_c
FROM workspace.gold.fact_weather_daily_summary f
JOIN workspace.gold.dim_city c ON f.city_id = c.city_id
ORDER BY c.city_name, f.observation_date;

-- COMMAND ----------

-- Query 3: Wettest & Windiest Cities Ranked Within Each Region (CTE + RANK Window Function)
WITH city_extremes AS (
    SELECT
        c.region_zone,
        c.city_name,
        ROUND(SUM(f.total_precipitation_mm), 2) AS total_rainfall_mm,
        MAX(f.max_wind_speed_kmh) AS peak_wind_kmh
    FROM workspace.gold.fact_weather_daily_summary f
    JOIN workspace.gold.dim_city c ON f.city_id = c.city_id
    GROUP BY c.region_zone, c.city_name
)
SELECT
    region_zone,
    city_name,
    total_rainfall_mm,
    peak_wind_kmh,
    RANK() OVER (PARTITION BY region_zone ORDER BY total_rainfall_mm DESC, peak_wind_kmh DESC) AS regional_severity_rank
FROM city_extremes
ORDER BY region_zone, regional_severity_rank;

-- COMMAND ----------

-- Query 4: Weekday vs. Weekend Weather & Comfort Index Comparison (Joins Fact + Date Dim)
SELECT
    d.is_weekend,
    CASE WHEN d.is_weekend THEN 'Weekend' ELSE 'Weekday' END AS day_type,
    COUNT(*) AS city_days_observed,
    ROUND(AVG(f.avg_temperature_c), 2) AS avg_temp_c,
    ROUND(AVG(f.avg_humidity_pct), 2) AS avg_humidity_pct,
    ROUND(AVG(f.total_precipitation_mm), 2) AS avg_daily_rain_mm
FROM workspace.gold.fact_weather_daily_summary f
JOIN workspace.gold.dim_date d ON f.date_key = d.date_key
GROUP BY d.is_weekend;

-- COMMAND ----------


-- Query 5: Weather Condition Distribution & Atmospheric Pressure Correlation (Joins Fact + Weather Code Dim)
SELECT
    w.weather_category,
    w.weather_description,
    COUNT(*) AS total_city_days,
    ROUND(AVG(f.avg_surface_pressure_hpa), 2) AS avg_pressure_hpa,
    ROUND(AVG(f.avg_humidity_pct), 2) AS avg_humidity_pct,
    ROUND(SUM(f.total_precipitation_mm), 2) AS cumulative_precip_mm
FROM workspace.gold.fact_weather_daily_summary f
JOIN workspace.gold.dim_weather_code w ON f.dominant_weather_code = w.weather_code
GROUP BY w.weather_category, w.weather_description
ORDER BY total_city_days DESC;