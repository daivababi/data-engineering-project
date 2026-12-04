{{ config(materialized='table', schema='gold') }}

WITH latest_per_feed AS (
    SELECT
        *,
        ROW_NUMBER() OVER (
            PARTITION BY file_version, stop_id
            ORDER BY dbt_valid_from DESC
        ) AS feed_version_rank
    FROM {{ ref('stop_snapshot') }}
)

SELECT
    dbt_scd_id AS stop_key,
    stop_id,
    stop_name,
    stop_lat,
    stop_lon,
    stop_area,
    authority,
    file_version,
    dbt_valid_from AS valid_from,
    dbt_valid_to AS valid_to,
    dbt_valid_to IS NULL AS is_current
FROM latest_per_feed
WHERE feed_version_rank = 1
