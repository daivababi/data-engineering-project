{{ config(materialized='table', schema='silver') }}

SELECT
    file_version,
    trip_id,
    stop_id,
    stop_sequence,
    arrival_time,
    split_part(arrival_time, ':', 1)::integer * 3600
        + split_part(arrival_time, ':', 2)::integer * 60
        + split_part(arrival_time, ':', 3)::integer AS arrival_offset_seconds,
    loaded_at
FROM {{ ref('silver_historical_stop_times') }}
WHERE file_version = (SELECT file_version FROM {{ ref('silver_current_gtfs_version') }})
