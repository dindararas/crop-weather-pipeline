{{
    config(
        materialized='table'
    )
}}
SELECT
    id
    , category
    , crop_name
    , kc_initial
    , kc_mid
    , kc_end
    , min_root_depth_m
    , depletion_fraction_p
    , CURRENT_DATETIME('Asia/Jakarta') AS dwh_created_at
FROM {{ ref('silver_crop') }}