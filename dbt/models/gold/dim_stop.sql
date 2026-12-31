{{
    config(
        materialized='table',
        schema='gold',
        post_hook=[
            "ALTER TABLE {{ this }} ADD CONSTRAINT pk_dim_stop_{{ invocation_id.replace('-', '')[:8] }} PRIMARY KEY (stop_key)"
        ]
    )
}}

SELECT
    md5(file_version || ':' || stop_id) AS stop_key,
    file_version,
    stop_id,
    stop_name,
    stop_lat AS latitude,
    stop_lon AS longitude,
    stop_area,
    is_active
FROM {{ ref('silver_historical_stops') }}
