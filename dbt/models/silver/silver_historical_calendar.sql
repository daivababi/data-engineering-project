{{ config(materialized='table', schema='silver') }}

SELECT
    file_version,
    NULLIF(TRIM(service_id), '') AS service_id,
    TO_DATE(start_date, 'YYYYMMDD') AS start_date,
    TO_DATE(end_date, 'YYYYMMDD') AS end_date,
    NULLIF(TRIM(monday), '')::integer = 1 AS monday,
    NULLIF(TRIM(tuesday), '')::integer = 1 AS tuesday,
    NULLIF(TRIM(wednesday), '')::integer = 1 AS wednesday,
    NULLIF(TRIM(thursday), '')::integer = 1 AS thursday,
    NULLIF(TRIM(friday), '')::integer = 1 AS friday,
    NULLIF(TRIM(saturday), '')::integer = 1 AS saturday,
    NULLIF(TRIM(sunday), '')::integer = 1 AS sunday
FROM {{ source('bronze', 'raw_calendar') }}
WHERE file_version IS NOT NULL
  AND NULLIF(TRIM(service_id), '') IS NOT NULL
