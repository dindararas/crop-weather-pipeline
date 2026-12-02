{{
    config(
        materialized='table'
    )
}}

SELECT 
    TRIM(CAST(crop_id AS STRING)) AS id
    , TRIM(LOWER(CAST(category AS STRING))) AS category
    , TRIM(LOWER(CAST(crop_name AS STRING))) AS crop_name
    , CAST(kc_ini AS FLOAT64) AS kc_initial
    , CAST(kc_mid AS FLOAT64) AS kc_mid
    , CAST(kc_end AS FLOAT64) AS kc_end
    , CAST(min_root_depth_m AS FLOAT64) AS min_root_depth_m
    , CAST(depletion_fraction_p AS FLOAT64) AS depletion_fraction_p
    , CURRENT_DATETIME('Asia/Jakarta') AS dwh_created_at
FROM {{ source('bronze', 'stg_crop') }}
WHERE crop_id IS NOT NULL
QUALIFY ROW_NUMBER() OVER (PARTITION BY TRIM(CAST(crop_id AS STRING)) ORDER BY crop_name) = 1