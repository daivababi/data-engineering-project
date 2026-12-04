{{ config(
    materialized='table',
    schema='silver',
    indexes=[{'columns': ['file_version', 'service_id', 'service_date'], 'unique': true}]
) }}

WITH regular_service_dates AS (
    SELECT
        calendar.file_version,
        calendar.service_id,
        generated.service_datetime::date AS service_date
    FROM {{ ref('silver_historical_calendar') }} AS calendar
    CROSS JOIN LATERAL generate_series(
        calendar.start_date::timestamp,
        calendar.end_date::timestamp,
        interval '1 day'
    ) AS generated(service_datetime)
    WHERE CASE EXTRACT(ISODOW FROM generated.service_datetime)::integer
        WHEN 1 THEN calendar.monday
        WHEN 2 THEN calendar.tuesday
        WHEN 3 THEN calendar.wednesday
        WHEN 4 THEN calendar.thursday
        WHEN 5 THEN calendar.friday
        WHEN 6 THEN calendar.saturday
        WHEN 7 THEN calendar.sunday
    END IS TRUE
      AND NOT EXISTS (
          SELECT 1
          FROM {{ ref('silver_historical_calendar_dates') }} AS exception
          WHERE exception.file_version = calendar.file_version
            AND exception.service_id = calendar.service_id
            AND exception.service_date = generated.service_datetime::date
      )
),
added_service_dates AS (
    SELECT DISTINCT file_version, service_id, service_date
    FROM {{ ref('silver_historical_calendar_dates') }}
    WHERE exception_type = 1
)
SELECT file_version, service_id, service_date
FROM regular_service_dates

UNION

SELECT file_version, service_id, service_date
FROM added_service_dates
