{{
    config(
        materialized='table'
    )
}}
SELECT 
    --create planting id : field_crop_planting_date
    CONCAT(UPPER(TRIM(CAST(f.id AS STRING))), '_', UPPER(REGEXP_REPLACE(TRIM(CAST(f.crop_name AS STRING)), r'\s+', '_')), '_', FORMAT_DATE('%Y%m%d', DATE(f.planting_date))) AS planting_id
    , f.id AS field_id
    , c.id AS crop_id
    , f.growth_stage
    , f.planting_date
    , f.harvest_date
    , CURRENT_DATETIME('Asia/Jakarta') AS dwh_created_at
FROM {{ref('silver_field')}} AS f
INNER JOIN {{ref('silver_crop')}} AS c
    ON f.crop_name = c.crop_name
WHERE f.crop_name IS NOT NULL
  AND f.planting_date IS NOT NULL