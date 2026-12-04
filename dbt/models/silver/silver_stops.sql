{{ config(
    materialized='table',
    unique_key='stop_id',
    schema='silver',
    indexes=[{'columns': ['stop_id'], 'unique': true}]
) }}

SELECT
    file_version,
    stop_id,
    stop_name,
    stop_lat,
    stop_lon,
    stop_area,
    is_active,
    loaded_at
FROM {{ ref('silver_historical_stops') }}
WHERE file_version = (SELECT file_version FROM {{ ref('silver_current_gtfs_version') }})
