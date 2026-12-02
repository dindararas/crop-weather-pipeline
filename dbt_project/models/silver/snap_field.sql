{{ config(
    materialized='table',
    schema='silver'
) }}

WITH raw_history AS (
    SELECT
        field_id,
        south,
        west,
        north,
        east,
        area_m2,
        crop,
        planting_date,
        growth_stage,
        harvest_date,
        COALESCE(
            SAFE_CAST(updated_at AS TIMESTAMP),
            TIMESTAMP(SAFE_CAST(planting_date AS DATE)),
            TIMESTAMP(SAFE.PARSE_DATE('%d/%m/%Y', CAST(planting_date AS STRING))),
            TIMESTAMP('1970-01-01 00:00:00 UTC')
        ) AS valid_from_ts
    FROM {{ source('bronze', 'stg_field') }}
),

dedup_same_timestamp AS (
    SELECT
        *,
        ROW_NUMBER() OVER (
            PARTITION BY field_id, valid_from_ts
            ORDER BY valid_from_ts DESC
        ) AS rn
    FROM raw_history
),

scd_versions AS (
    SELECT
        TO_HEX(MD5(CONCAT(CAST(field_id AS STRING), '|', CAST(valid_from_ts AS STRING)))) AS dbt_scd_id,
        field_id,
        south,
        west,
        north,
        east,
        area_m2,
        crop,
        planting_date,
        growth_stage,
        harvest_date,
        valid_from_ts AS updated_at,
        valid_from_ts AS dbt_updated_at,
        valid_from_ts AS dbt_valid_from,
        LEAD(valid_from_ts) OVER (
            PARTITION BY field_id
            ORDER BY valid_from_ts ASC
        ) AS dbt_valid_to
    FROM dedup_same_timestamp
    WHERE rn = 1
)

SELECT * FROM scd_versions