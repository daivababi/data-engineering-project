{{ config(
    materialized='table',
    schema='silver',
    indexes=[{'columns': ['file_version', 'trip_id', 'stop_sequence']}]
) }}

WITH typed AS (
    SELECT
        file_version,
        NULLIF(TRIM(trip_id), '') AS trip_id,
        NULLIF(TRIM(stop_id), '') AS stop_id,
        NULLIF(TRIM(stop_sequence), '') AS stop_sequence_text,
        NULLIF(TRIM(arrival_time), '') AS arrival_time,
        loaded_at
    FROM {{ source('bronze', 'raw_stop_times') }}
),
validated AS (
    SELECT
        file_version,
        trip_id,
        stop_id,
        stop_sequence_text::integer AS stop_sequence,
        arrival_time,
        loaded_at
    FROM typed
    WHERE trip_id IS NOT NULL
      AND stop_id IS NOT NULL
      AND stop_sequence_text ~ '^[0-9]+$'
      AND arrival_time ~ '^[0-9]+:[0-5][0-9]:[0-5][0-9]$'
)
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
FROM validated
