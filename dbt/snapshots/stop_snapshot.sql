{% snapshot stop_snapshot %}

{{
    config(
        target_schema='gold',
        unique_key='stop_id',
        strategy='check',
        invalidate_hard_deletes=True,
        check_cols=[
            'file_version',
            'stop_name',
            'stop_lat',
            'stop_lon',
            'stop_area',
            'authority'
        ]
    )
}}

SELECT
    file_version,
    stop_id,
    stop_name,
    stop_lat,
    stop_lon,
    stop_area,
    authority
FROM {{ ref('silver_stops') }}

{% endsnapshot %}
