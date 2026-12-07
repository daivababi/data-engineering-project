CREATE SCHEMA IF NOT EXISTS silver;

CREATE TABLE IF NOT EXISTS silver.observed_stop_arrival (
    arrival_id          BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    source_poll_id      UUID NOT NULL,
    source_item_index   INTEGER NOT NULL,
    device_id           TEXT NOT NULL,
    gtfs_trip_id        TEXT NOT NULL,
    gtfs_file_version   TEXT,
    line_no             TEXT,
    service_date        DATE NOT NULL,
    stop_id             TEXT NOT NULL,
    stop_name           TEXT,
    stop_sequence       INTEGER NOT NULL,
    scheduled_arrival   TIMESTAMPTZ NOT NULL,
    actual_arrival      TIMESTAMPTZ NOT NULL,
    exact_delay         INTERVAL NOT NULL,
    delay_minutes       INTEGER NOT NULL CHECK (delay_minutes >= 0),
    distance_meters     DOUBLE PRECISION NOT NULL,
    created_at          TIMESTAMPTZ NOT NULL DEFAULT now(),
    UNIQUE (gtfs_trip_id, service_date, stop_sequence),
    FOREIGN KEY (source_poll_id, source_item_index)
        REFERENCES silver.vehicle_observation (source_poll_id, source_item_index)
);

COMMENT ON COLUMN silver.observed_stop_arrival.exact_delay IS
    'Signed actual_arrival minus scheduled_arrival interval at timestamp precision.';

CREATE INDEX IF NOT EXISTS ix_observed_stop_arrival_trip_date
    ON silver.observed_stop_arrival (
        gtfs_trip_id, gtfs_file_version, service_date, stop_sequence
    );

CREATE TABLE IF NOT EXISTS silver.stop_event_processing (
    source_poll_id      UUID NOT NULL,
    source_item_index   INTEGER NOT NULL,
    processed_at        TIMESTAMPTZ NOT NULL DEFAULT now(),
    outcome             TEXT NOT NULL CHECK (outcome IN (
        'invalid_observation', 'inactive_service', 'no_stop_within_radius',
        'arrival_recorded', 'arrival_already_recorded'
    )),
    arrival_id          BIGINT REFERENCES silver.observed_stop_arrival (arrival_id),
    PRIMARY KEY (source_poll_id, source_item_index),
    FOREIGN KEY (source_poll_id, source_item_index)
        REFERENCES silver.vehicle_observation (source_poll_id, source_item_index)
);

CREATE INDEX IF NOT EXISTS ix_vehicle_observation_unprocessed
    ON silver.vehicle_observation (observed_at, source_poll_id, source_item_index);
