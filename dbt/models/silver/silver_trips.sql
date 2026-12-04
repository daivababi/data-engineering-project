{{ config(materialized='table', schema='silver') }}

SELECT *
FROM {{ ref('silver_historical_trips') }}
WHERE file_version = (SELECT file_version FROM {{ ref('silver_current_gtfs_version') }})
