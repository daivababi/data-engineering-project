{{ config(materialized='view', schema='silver') }}

SELECT
    file_version,
    md5(service_id || ':' || service_date::text) AS service_date_key,
    service_id,
    service_date
FROM {{ ref('silver_historical_service_dates') }}
WHERE file_version = (SELECT file_version FROM {{ ref('silver_current_gtfs_version') }})
