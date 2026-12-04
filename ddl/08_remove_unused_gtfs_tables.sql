-- Remove GTFS tables not used by the current MVP pipeline.
-- shapes.txt remains ingested for a possible future route-map feature.

BEGIN;

-- Older deployments have a view backed by silver_calendar_dates. The retained
-- dbt model recreates this view from historical Silver data on the next GTFS
-- refresh.
DROP VIEW IF EXISTS silver.silver_service_dates;

DROP TABLE IF EXISTS silver.silver_scheduled_arrivals;
DROP TABLE IF EXISTS silver.silver_calendar_dates;
DROP TABLE IF EXISTS silver.silver_calendar;

DROP TABLE IF EXISTS bronze.raw_agency;
DROP TABLE IF EXISTS bronze.raw_calendar_attributes;
DROP TABLE IF EXISTS bronze.raw_directions;
DROP TABLE IF EXISTS bronze.raw_feed_info;
DROP TABLE IF EXISTS bronze.raw_route_attributes;

COMMIT;
