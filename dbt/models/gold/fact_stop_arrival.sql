{{ config(materialized='table', schema='gold') }}

WITH arrivals AS (
    SELECT
        arrival_id,
        gtfs_trip_id,
        gtfs_file_version,
        service_date,
        stop_id,
        line_no AS observed_line_no,
        stop_sequence,
        scheduled_arrival,
        actual_arrival,
        delay_minutes,
        distance_meters,
        gtfs_file_version IS NULL AS is_legacy_mapping
    FROM {{ source('silver', 'observed_stop_arrival') }}
),
enriched AS (
    SELECT
        arrival.*,
        stop.stop_key,
        stop.stop_name,
        trip.trip_key,
        trip.route_short_name
    FROM arrivals AS arrival
    LEFT JOIN {{ ref('dim_stop') }} AS stop
        ON stop.stop_id = arrival.stop_id
        AND (
            stop.file_version = arrival.gtfs_file_version
            OR (arrival.gtfs_file_version IS NULL AND stop.is_current)
        )
    LEFT JOIN {{ ref('dim_trip') }} AS trip
        ON trip.trip_id = arrival.gtfs_trip_id
        AND (
            trip.file_version = arrival.gtfs_file_version
            OR (arrival.gtfs_file_version IS NULL AND trip.is_current)
        )
)

SELECT
    arrival.arrival_id,
    TO_CHAR(arrival.service_date, 'YYYYMMDD')::integer AS date_key,
    arrival.stop_key,
    arrival.trip_key,
    arrival.gtfs_file_version,
    arrival.gtfs_trip_id,
    arrival.stop_id,
    arrival.stop_name,
    COALESCE(arrival.route_short_name, arrival.observed_line_no) AS line_no,
    arrival.service_date,
    arrival.stop_sequence,
    arrival.scheduled_arrival,
    arrival.actual_arrival,
    arrival.delay_minutes,
    arrival.distance_meters,
    arrival.is_legacy_mapping
FROM enriched AS arrival
