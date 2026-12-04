{{ config(materialized='view', schema='silver') }}

SELECT file_version
FROM {{ source('bronze', 'gtfs_feed_run') }}
WHERE is_current
