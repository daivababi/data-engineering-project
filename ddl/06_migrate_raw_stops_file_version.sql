-- Upgrade databases created before GTFS versioning.
-- Existing rows have no recoverable source-file version, so they are retained
-- under the explicit legacy_pre_versioning version label.

BEGIN;

ALTER TABLE bronze.raw_stops
    ADD COLUMN IF NOT EXISTS file_version TEXT;

ALTER TABLE bronze.raw_stops
    ADD COLUMN IF NOT EXISTS is_active BOOLEAN NOT NULL DEFAULT TRUE;

UPDATE bronze.raw_stops
SET is_active = TRUE
WHERE is_active IS NULL;

UPDATE bronze.raw_stops
SET file_version = 'legacy_pre_versioning'
WHERE file_version IS NULL;

ALTER TABLE bronze.raw_stops
    ALTER COLUMN file_version SET NOT NULL;

DO $$
DECLARE
    primary_key_name TEXT;
    primary_key_columns TEXT[];
BEGIN
    SELECT constraint_name,
           array_agg(attribute.attname ORDER BY key_column.ordinality)
    INTO primary_key_name, primary_key_columns
    FROM information_schema.table_constraints AS table_constraint
    JOIN unnest(
        (
            SELECT conkey
            FROM pg_constraint
            WHERE conname = table_constraint.constraint_name
              AND conrelid = 'bronze.raw_stops'::regclass
        )
    ) WITH ORDINALITY AS key_column(attnum, ordinality) ON TRUE
    JOIN pg_attribute AS attribute
      ON attribute.attrelid = 'bronze.raw_stops'::regclass
     AND attribute.attnum = key_column.attnum
    WHERE table_constraint.table_schema = 'bronze'
      AND table_constraint.table_name = 'raw_stops'
      AND table_constraint.constraint_type = 'PRIMARY KEY'
    GROUP BY constraint_name;

    IF primary_key_name IS NOT NULL
       AND primary_key_columns IS DISTINCT FROM ARRAY['stop_id', 'file_version'] THEN
        EXECUTE format(
            'ALTER TABLE bronze.raw_stops DROP CONSTRAINT %I',
            primary_key_name
        );
    END IF;

    IF NOT EXISTS (
        SELECT 1
        FROM pg_constraint
        WHERE conrelid = 'bronze.raw_stops'::regclass
          AND contype = 'p'
    ) THEN
        ALTER TABLE bronze.raw_stops
            ADD CONSTRAINT raw_stops_pkey PRIMARY KEY (stop_id, file_version);
    END IF;
END $$;

COMMIT;
