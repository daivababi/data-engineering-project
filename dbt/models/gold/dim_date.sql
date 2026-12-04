{{ config(materialized='table', schema='gold') }}

WITH all_dates AS (
    SELECT service_date AS date_day
    FROM {{ ref('silver_service_dates') }}

    UNION

    SELECT service_date AS date_day
    FROM {{ source('silver', 'observed_stop_arrival') }}
)

SELECT
    TO_CHAR(date_day, 'YYYYMMDD')::integer AS date_key,
    date_day,
    EXTRACT(YEAR FROM date_day)::integer AS year,
    EXTRACT(QUARTER FROM date_day)::integer AS quarter,
    EXTRACT(MONTH FROM date_day)::integer AS month,
    EXTRACT(DAY FROM date_day)::integer AS day_of_month,
    EXTRACT(ISODOW FROM date_day)::integer AS day_of_week,
    EXTRACT(ISODOW FROM date_day)::integer BETWEEN 1 AND 5 AS is_weekday
FROM all_dates
