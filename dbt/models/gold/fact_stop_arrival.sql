{{
    config(
        materialized='table',
        schema='gold',
        post_hook=[
            "ALTER TABLE {{ this }} ADD CONSTRAINT pk_fact_stop_arrival_{{ invocation_id.replace('-', '')[:8] }} PRIMARY KEY (arrival_key)",
            "ALTER TABLE {{ this }} ADD CONSTRAINT fk_fact_stop_arrival_date_{{ invocation_id.replace('-', '')[:8] }} FOREIGN KEY (date_key) REFERENCES {{ ref('dim_date') }} (date_key)",
            "ALTER TABLE {{ this }} ADD CONSTRAINT fk_fact_stop_arrival_stop_{{ invocation_id.replace('-', '')[:8] }} FOREIGN KEY (stop_key) REFERENCES {{ ref('dim_stop') }} (stop_key)",
            "ALTER TABLE {{ this }} ADD CONSTRAINT fk_fact_stop_arrival_trip_{{ invocation_id.replace('-', '')[:8] }} FOREIGN KEY (trip_key) REFERENCES {{ ref('dim_trip') }} (trip_key)"
        ]
    )
}}

WITH arrivals AS (
    SELECT
        arrival_id AS arrival_key,
        gtfs_file_version,
        gtfs_trip_id,
        stop_id,
        stop_name,
        service_date,
        stop_sequence,
        scheduled_arrival,
        actual_arrival,
        exact_delay,
        delay_minutes,
        distance_meters,
        line_no,
        TO_CHAR(service_date, 'YYYYMMDD')::integer AS date_key
    FROM {{ source('silver', 'observed_stop_arrival') }}
),

resolved AS (
    SELECT
        a.*,
        trip.trip_key,
        stop.stop_key
    FROM arrivals AS a
    LEFT JOIN {{ ref('dim_trip') }} AS trip
        ON trip.file_version = a.gtfs_file_version
        AND trip.trip_id = a.gtfs_trip_id
    LEFT JOIN {{ ref('dim_stop') }} AS stop
        ON stop.file_version = a.gtfs_file_version
        AND stop.stop_id = a.stop_id
)

SELECT
    arrival_key,
    date_key,
    stop_key,
    trip_key,
    line_no,
    stop_id,
    stop_name,
    service_date,
    stop_sequence,
    scheduled_arrival,
    actual_arrival,
    exact_delay,
    delay_minutes,
    distance_meters
FROM resolved
