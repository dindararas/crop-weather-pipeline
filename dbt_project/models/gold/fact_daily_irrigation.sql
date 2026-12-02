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

WITH weather AS (
    SELECT * FROM {{ ref('silver_daily_weather') }}
)

, base AS (
    SELECT 
        w.period
        , p.field_id
        , p.crop_id
        , c.crop_name
        , p.planting_id
        , p.growth_stage
        , f.area_m2
        -- weather & soil telemetry
        , w.avg_temperature
        , w.precipitation_mm
        , w.daylight_hours
        , w.avg_soil_temperature_6cm
        , w.avg_soil_moisture_3_to_9cm
        , w.avg_soil_moisture_9_to_27cm
        , ROUND((0.25 * w.avg_soil_moisture_3_to_9cm) + (0.75 * w.avg_soil_moisture_9_to_27cm), 4) AS root_zone_moisture
        -- crop coefficient (Kc) by growth stage
        , CASE 
            WHEN p.growth_stage = 'initial' THEN c.kc_initial
            WHEN p.growth_stage = 'mid' THEN c.kc_mid
            ELSE c.kc_end
        END AS crop_coefficient_kc
        -- p value for Blaney-Criddle method
        , COALESCE(p_ref.p_value, ROUND(w.daylight_hours / 43.8, 4)) AS daylight_pct_p
        -- effective rainfall = 80% of daily rainfall
        , ROUND(0.8 * w.precipitation_mm, 2) AS effective_rainfall_mm
        -- constant daily deep percolation loss (mm/day)
        , 4.0 AS deep_percolation_mm
        -- field irrigation system flow rate: 15 liters/sec = 900 liters/min
        , 900.0 AS assumed_flow_liters_per_minute
    FROM weather w
    INNER JOIN {{ ref('dim_planting') }} p
        ON w.field_id = p.field_id
        AND w.period BETWEEN p.planting_date AND COALESCE(p.harvest_date, CURRENT_DATE('Asia/Jakarta'))
    LEFT JOIN {{ ref('dim_field') }} f
        ON p.field_id = f.id
    LEFT JOIN {{ ref('dim_crop') }} c
        ON p.crop_id = c.id
    LEFT JOIN {{ ref('ref_blaney_criddle_p') }} p_ref
        ON ROUND(((f.north_coordinate + f.south_coordinate) / 2.0) / 2.5) * 2.5 = p_ref.latitude_deg
       AND EXTRACT(MONTH FROM w.period) = p_ref.month
)

, evapotranspiration AS (
    SELECT
        *
        -- ET0 Blaney-Criddle: p * (0.46 * T_mean + 8)
        , ROUND(daylight_pct_p * (0.46 * avg_temperature + 8.0), 2) AS et0_mm
        -- ETc (daily crop water requirement): ET0 * Kc
        , ROUND((daylight_pct_p * (0.46 * avg_temperature + 8.0)) * crop_coefficient_kc, 2) AS etc_mm
    FROM base
)

SELECT
    period
    , planting_id
    , field_id
    , crop_id
    , crop_name
    , growth_stage
    , area_m2
    , avg_temperature
    , precipitation_mm
    , effective_rainfall_mm
    , daylight_hours
    , avg_soil_temperature_6cm
    , avg_soil_moisture_3_to_9cm
    , avg_soil_moisture_9_to_27cm
    , root_zone_moisture
    , daylight_pct_p
    , crop_coefficient_kc
    , et0_mm
    , etc_mm
    , deep_percolation_mm
    -- Net daily irrigation requirement (mm): ETc + deep percolation - effective rainfall
    , GREATEST(0.0, ROUND((etc_mm + deep_percolation_mm) - effective_rainfall_mm, 2)) AS net_irrigation_mm
    -- Recommended irrigation volume (liters)
    , ROUND(GREATEST(0.0, (etc_mm + deep_percolation_mm) - effective_rainfall_mm) * COALESCE(area_m2, 0), 1) AS recommended_irrigation_liters
    -- Estimated irrigation duration (minutes) at 900 L/min
    , ROUND(
        SAFE_DIVIDE(
            GREATEST(0.0, (etc_mm + deep_percolation_mm) - effective_rainfall_mm) * COALESCE(area_m2, 0),
            assumed_flow_liters_per_minute
        ),
        1
      ) AS estimated_irrigation_minutes
    , CURRENT_DATETIME('Asia/Jakarta') AS dwh_created_at
FROM evapotranspiration