{{ config(materialized='table', schema='gold') }}

WITH latest_per_feed AS (
    SELECT
        *,
        ROW_NUMBER() OVER (
            PARTITION BY file_version, trip_id
            ORDER BY dbt_valid_from DESC
        ) AS feed_version_rank
    FROM {{ ref('trip_snapshot') }}
)

SELECT
    dbt_scd_id AS trip_key,
    trip_id,
    route_id,
    route_short_name,
    route_long_name,
    service_id,
    direction_id,
    trip_headsign,
    file_version,
    dbt_valid_from AS valid_from,
    dbt_valid_to AS valid_to,
    dbt_valid_to IS NULL AS is_current
FROM latest_per_feed
WHERE feed_version_rank = 1
