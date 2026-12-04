{% snapshot trip_stop_schedule_snapshot %}

{{ config(
    target_schema='silver',
    unique_key='trip_stop_key',
    strategy='check',
    check_cols=[
        'trip_id',
        'service_id',
        'route_id',
        'line_no',
        'route_name',
        'direction_id',
        'stop_id',
        'stop_name',
        'stop_sequence',
        'scheduled_arrival_gtfs',
        'scheduled_arrival_offset'
    ],
    invalidate_hard_deletes=True
) }}

SELECT
    file_version,
    trip_stop_key,
    trip_id,
    service_id,
    route_id,
    line_no,
    route_name,
    direction_id,
    stop_id,
    stop_name,
    stop_sequence,
    scheduled_arrival_gtfs,
    scheduled_arrival_offset
FROM {{ ref('silver_trip_stop_schedule') }}

{% endsnapshot %}
