{{
    config(
        materialized='table',
        partition_by={
            'field': 'period',
            'data_type': 'date',
            'granularity': 'day'
        }
    )
}}

WITH daily_bronze AS (
    SELECT * FROM {{source('bronze', 'stg_weather_daily')}}
    {% if is_incremental() %}
        {% if var('backfill_start_date', none) is not none %}
            WHERE DATE(time) >= DATE('{{ var("backfill_start_date") }}')
        {% else %}
            -- take weather+soil data at least 3 days before just in case there will be missing weather data due to pipeline error
            WHERE DATE(time) >= DATE_SUB(CURRENT_DATE('Asia/Jakarta'), INTERVAL 3 DAY)
        {% endif %}
    {% endif %}
)

, hourly_bronze AS (
    SELECT * FROM {{source('bronze', 'stg_weather_hourly')}}
    {% if is_incremental() %}
        {% if var('backfill_start_date', none) is not none %}
            WHERE DATE(time) >= DATE('{{ var("backfill_start_date") }}')
        {% else %}
            -- take weather+soil data at least 3 days before just in case there will be missing weather data due to pipeline error
            WHERE DATE(time) >= DATE_SUB(CURRENT_DATE('Asia/Jakarta'), INTERVAL 3 DAY)
        {% endif %}
    {% endif %}
)

-- DATA TRANSFORMATION
-- deduplication
-- handle anomaly : temp > 0, precipitation >= 0
-- filter null values in field_id
-- data casting
, transformed_daily AS (
    SELECT
        DATE(time) AS period
        , TRIM(CAST(field_id AS STRING)) AS field_id
        , CAST(temperature_2m_max AS FLOAT64) AS max_temperature
        , CAST(temperature_2m_min AS FLOAT64) AS min_temperature
        , CAST(temperature_2m_mean AS FLOAT64) AS avg_temperature
        , GREATEST(CAST(precipitation_sum AS FLOAT64), 0.0) AS precipitation_mm
        , ROUND(CAST(daylight_duration AS FLOAT64) / 3600.0, 2) AS daylight_hours
        , CURRENT_DATETIME('Asia/Jakarta') AS dwh_created_at
    FROM daily_bronze
    WHERE 1 = 1 
        AND field_id IS NOT NULL 
        AND time IS NOT NULL
    --deduplication : take the latest one
    QUALIFY ROW_NUMBER() OVER(PARTITION BY TRIM(CAST(field_id AS STRING)), DATE(time)
    ORDER BY TIMESTAMP(ingested_at) DESC ) = 1
)

, transformed_hourly AS (
    SELECT 
        TRIM(CAST(field_id AS STRING)) AS field_id
        , TIMESTAMP(time) AS hourly_at
        , DATE(TIMESTAMP(time)) AS period
        , CAST(soil_temperature_6cm AS FLOAT64) AS soil_temperature_6cm
        , CAST(soil_moisture_3_to_9cm AS FLOAT64) AS soil_moisture_3_to_9cm
        , CAST(soil_moisture_9_to_27cm AS FLOAT64) AS soil_moisture_9_to_27cm
        , CURRENT_DATETIME('Asia/Jakarta') AS dwh_created_at
    FROM hourly_bronze
    WHERE 1 = 1 
        AND field_id IS NOT NULL 
        AND time IS NOT NULL
    --deduplication : take the latest one
    QUALIFY ROW_NUMBER() OVER(PARTITION BY TRIM(CAST(field_id AS STRING)), TIMESTAMP(time)
    ORDER BY TIMESTAMP(ingested_at) DESC ) = 1
)

-- aggregate hourly data to be daily data
, hourly_agg AS (
    SELECT 
        period
        , field_id
        , ROUND(AVG(soil_temperature_6cm), 2) AS avg_soil_temperature_6cm
        , ROUND(AVG(soil_moisture_3_to_9cm), 2) AS avg_soil_moisture_3_to_9cm
        , ROUND(AVG(soil_moisture_9_to_27cm), 2) AS avg_soil_moisture_9_to_27cm
    FROM transformed_hourly
    GROUP BY ALL
)

-- main query
SELECT 
    d.period
    , d.field_id
    , d.max_temperature
    , d.min_temperature
    , d.avg_temperature
    , d.precipitation_mm
    , d.daylight_hours
    , h.avg_soil_temperature_6cm
    , h.avg_soil_moisture_3_to_9cm
    , h.avg_soil_moisture_9_to_27cm
    , d.dwh_created_at
FROM transformed_daily d
LEFT JOIN hourly_agg h
    ON d.field_id = h.field_id AND d.period = h.period
WHERE d.period <= CURRENT_DATE('Asia/Jakarta')