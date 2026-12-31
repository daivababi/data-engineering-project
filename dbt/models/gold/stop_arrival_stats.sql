{{
    config(
        materialized='table',
        schema='gold',
        post_hook=[
            "ALTER TABLE {{ this }} ADD CONSTRAINT pk_stop_arrival_stats_{{ invocation_id.replace('-', '')[:8] }} PRIMARY KEY (date_key, stop_key, line_no, hour_of_day)",
            "ALTER TABLE {{ this }} ADD CONSTRAINT fk_stop_arrival_stats_date_{{ invocation_id.replace('-', '')[:8] }} FOREIGN KEY (date_key) REFERENCES {{ ref('dim_date') }} (date_key)",
            "ALTER TABLE {{ this }} ADD CONSTRAINT fk_stop_arrival_stats_stop_{{ invocation_id.replace('-', '')[:8] }} FOREIGN KEY (stop_key) REFERENCES {{ ref('dim_stop') }} (stop_key)"
        ]
    )
}}

WITH base AS (
    SELECT
        date_key,
        stop_key,
        line_no,
        stop_id,
        stop_name,
        service_date AS date,
        EXTRACT(HOUR FROM scheduled_arrival)::integer AS hour_of_day,
        delay_minutes
    FROM {{ ref('fact_stop_arrival') }}
)

SELECT
    date_key,
    stop_key,
    line_no,
    stop_id,
    stop_name,
    date,
    hour_of_day,
    COUNT(*)::bigint AS total_arrivals,
    SUM(delay_minutes)::bigint AS total_delay_minutes,
    COUNT(*) FILTER (WHERE delay_minutes <= 1)::bigint AS on_time_arrivals,
    COUNT(*) FILTER (WHERE delay_minutes >= 2 AND delay_minutes <= 5)::bigint AS moderate_delay_arrivals,
    COUNT(*) FILTER (WHERE delay_minutes >= 6)::bigint AS severe_delay_arrivals,
    ROUND(AVG(delay_minutes)::numeric, 2) AS avg_delay_minutes,
    ROUND(100.0 * COUNT(*) FILTER (WHERE delay_minutes <= 1) / NULLIF(COUNT(*), 0), 2) AS on_time_pct,
    ROUND(100.0 * COUNT(*) FILTER (WHERE delay_minutes >= 2 AND delay_minutes <= 5) / NULLIF(COUNT(*), 0), 2) AS moderate_delay_pct,
    ROUND(100.0 * COUNT(*) FILTER (WHERE delay_minutes >= 6) / NULLIF(COUNT(*), 0), 2) AS severe_delay_pct
FROM base
GROUP BY
    date_key,
    stop_key,
    line_no,
    stop_id,
    stop_name,
    date,
    hour_of_day