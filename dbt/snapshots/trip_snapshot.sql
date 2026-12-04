{% snapshot trip_snapshot %}

{{
    config(
        target_schema='gold',
        unique_key='trip_id',
        strategy='check',
        invalidate_hard_deletes=True,
        check_cols=[
            'file_version',
            'route_id',
            'route_short_name',
            'route_long_name',
            'service_id',
            'direction_id',
            'trip_headsign'
        ]
    )
}}

SELECT
    trip.file_version,
    trip.trip_id,
    trip.route_id,
    route.route_short_name,
    route.route_long_name,
    trip.service_id,
    trip.direction_id,
    trip.trip_headsign
FROM {{ ref('silver_trips') }} AS trip
LEFT JOIN {{ ref('silver_routes') }} AS route
    ON route.file_version = trip.file_version
    AND route.route_id = trip.route_id

{% endsnapshot %}
