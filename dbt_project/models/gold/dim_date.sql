{{
    config(
        materialized='table'
    )
}}
SELECT
    CAST(FORMAT_DATE('%Y%m%d', d) AS INT64) AS date_key
    , d AS full_date
    , EXTRACT(YEAR FROM d) AS year
    , EXTRACT(QUARTER FROM d) AS quarter
    , EXTRACT(MONTH FROM d) AS month
    , FORMAT_DATE('%B', d) AS month_name
    , EXTRACT(ISOWEEK FROM d) AS week
    , EXTRACT(DAY FROM d) AS day_of_month
    , FORMAT_DATE('%A', d) AS day_name
    , EXTRACT(DAYOFWEEK FROM d) IN (1, 7) AS is_weekend -- 1 = sunday, 7 = saturday
    , CURRENT_DATETIME('Asia/Jakarta') AS dwh_created_at
FROM UNNEST(
    GENERATE_DATE_ARRAY(
        (SELECT MIN(planting_date) FROM {{ ref('silver_field') }}),
        DATE_ADD(CURRENT_DATE('Asia/Jakarta'), INTERVAL 30 DAY),
        INTERVAL 1 DAY
    )
) AS d