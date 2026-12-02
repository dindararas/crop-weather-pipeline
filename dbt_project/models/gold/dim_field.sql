{{
    config(
        materialized='table'
    )
}}
SELECT 
    id
    , south_coordinate
    , west_coordinate
    , north_coordinate
    , east_coordinate
    , area_m2
    , IF(harvest_date IS NULL, 'active', 'non-active') AS status
    , CURRENT_DATETIME('Asia/Jakarta') AS dwh_created_at
FROM {{ref('silver_field')}}