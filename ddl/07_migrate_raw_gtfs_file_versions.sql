-- Upgrade raw GTFS tables created before feed versioning.
-- Their existing rows cannot be assigned a real historical file hash, so they
-- are retained under the explicit legacy_pre_versioning label.

BEGIN;

DO $$
DECLARE
    table_name TEXT;
BEGIN
    FOREACH table_name IN ARRAY ARRAY[
        'raw_calendar',
        'raw_calendar_dates',
        'raw_routes',
        'raw_shapes',
        'raw_stop_times',
        'raw_trips'
    ]
    LOOP
        IF to_regclass('bronze.' || table_name) IS NOT NULL THEN
            EXECUTE format(
                'ALTER TABLE bronze.%I ADD COLUMN IF NOT EXISTS file_version TEXT',
                table_name
            );
            EXECUTE format(
                'UPDATE bronze.%I SET file_version = %L WHERE file_version IS NULL',
                table_name,
                'legacy_pre_versioning'
            );
            EXECUTE format(
                'ALTER TABLE bronze.%I ALTER COLUMN file_version SET NOT NULL',
                table_name
            );
        END IF;
    END LOOP;
END $$;

COMMIT;
