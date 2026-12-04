{% snapshot stop_snapshot %}

{{ config(
    target_schema='silver',
    unique_key='stop_id',
    strategy='check',
    check_cols=['stop_name', 'stop_lat', 'stop_lon', 'stop_area', 'is_active'],
    invalidate_hard_deletes=True
) }}

SELECT
    file_version,
    stop_id,
    stop_name,
    stop_lat,
    stop_lon,
    stop_area,
    is_active
FROM {{ ref('silver_stops') }}

{% endsnapshot %}
