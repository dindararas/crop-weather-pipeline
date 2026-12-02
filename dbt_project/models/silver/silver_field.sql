{{
    config(
        materialized='table',
        schema='silver'
    )
}}

SELECT
    TRIM(CAST(field_id AS STRING)) AS id,
    CAST(south AS FLOAT64) AS south_coordinate,
    CAST(west AS FLOAT64) AS west_coordinate,
    CAST(north AS FLOAT64) AS north_coordinate,
    CAST(east AS FLOAT64) AS east_coordinate,
    CAST(area_m2 AS FLOAT64) AS area_m2,
    LOWER(TRIM(CAST(crop AS STRING))) AS crop_name,
    COALESCE(
        SAFE.PARSE_DATE('%d/%m/%Y', TRIM(CAST(planting_date AS STRING))),
        SAFE.PARSE_DATE('%Y-%m-%d', TRIM(CAST(planting_date AS STRING)))
    ) AS planting_date,
    COALESCE(
        SAFE.PARSE_DATE('%d/%m/%Y', TRIM(CAST(harvest_date AS STRING))),
        SAFE.PARSE_DATE('%Y-%m-%d', TRIM(CAST(harvest_date AS STRING)))
    ) AS harvest_date,
    CASE
        WHEN LOWER(TRIM(CAST(growth_stage AS STRING))) IN ('init', 'initial', 'initial_stage') THEN 'initial'
        WHEN LOWER(TRIM(CAST(growth_stage AS STRING))) IN ('mid', 'mid_season', 'middle') THEN 'mid'
        WHEN LOWER(TRIM(CAST(growth_stage AS STRING))) IN ('late', 'late_season', 'end') THEN 'late'
        ELSE LOWER(TRIM(CAST(growth_stage AS STRING)))
    END AS growth_stage,
    CURRENT_DATETIME('Asia/Jakarta') AS dwh_created_at
FROM {{ ref('snap_field') }}
WHERE dbt_valid_to IS NULL