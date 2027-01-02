#!/usr/bin/env python3

"""Derive confirmed stop-arrival facts from cleaned Ridango vehicle observations."""

from __future__ import annotations

import logging
import os
import time
import psycopg2

POSTGRES_HOST = os.getenv("POSTGRES_HOST", "postgres")
POSTGRES_PORT = int(os.getenv("POSTGRES_PORT", "5432"))
POSTGRES_DB = os.environ["POSTGRES_DB"]
POSTGRES_USER = os.environ["POSTGRES_USER"]
POSTGRES_PASSWORD = os.environ["POSTGRES_PASSWORD"]
FACT_GENERATOR_INTERVAL_SECONDS = float(
    os.getenv("FACT_GENERATOR_INTERVAL_SECONDS", "10")
)
FACT_GENERATOR_BATCH_SIZE = int(os.getenv("FACT_GENERATOR_BATCH_SIZE", "500"))
STOP_RADIUS_METERS = float(os.getenv("STOP_RADIUS_METERS", "25"))
logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
logger = logging.getLogger(__name__)


def postgres_connection():
    return psycopg2.connect(
        host=POSTGRES_HOST,
        port=POSTGRES_PORT,
        dbname=POSTGRES_DB,
        user=POSTGRES_USER,
        password=POSTGRES_PASSWORD,
        options="-c timezone=Europe/Tallinn",
    )


def gtfs_file_version_at(cursor, observed_at):
    cursor.execute(
        """
        SELECT file_version
        FROM bronze.gtfs_feed_run
        WHERE activated_at <= %s
        ORDER BY activated_at DESC
        LIMIT 1
        """,
        (observed_at,),
    )
    row = cursor.fetchone()
    return row[0] if row else None


def unprocessed_observations(connection):
    with connection.cursor() as cursor:
        cursor.execute(
            """
            SELECT
                observation.source_poll_id,
                observation.source_item_index,
                observation.device_id,
                observation.gtfs_trip_id,
                observation.gtfs_file_version,
                observation.service_date,
                observation.observed_at,
                observation.latitude,
                observation.longitude,
                observation.is_valid
            FROM silver.vehicle_observation AS observation
            LEFT JOIN silver.stop_event_processing AS processed
                ON processed.source_poll_id = observation.source_poll_id
                AND processed.source_item_index = observation.source_item_index
            WHERE processed.source_poll_id IS NULL
            ORDER BY observation.observed_at NULLS LAST,
                observation.source_poll_id,
                observation.source_item_index
            LIMIT %s
            """,
            (FACT_GENERATOR_BATCH_SIZE,),
        )
        observations = cursor.fetchall()

    # A SELECT starts a PostgreSQL transaction in psycopg2.  Do not leave that
    # transaction idle between polling cycles: the cleaner runs startup DDL and
    # may need a table lock.
    connection.commit()
    return observations


def service_is_active(cursor, gtfs_trip_id, gtfs_file_version, service_date) -> bool:
    # GTFS service dates include calendar exceptions, such as Sunday service on holidays.
    cursor.execute(
        """
        SELECT EXISTS (
            SELECT 1
            FROM silver.silver_historical_trips AS trip
            JOIN silver.silver_historical_service_dates AS service
                ON service.file_version = trip.file_version
                AND service.service_id = trip.service_id
            WHERE trip.trip_id = %s
              AND trip.file_version = %s
              AND service.service_date = %s
        )
        """,
        (gtfs_trip_id, gtfs_file_version, service_date),
    )
    return cursor.fetchone()[0]


def closest_future_stop(cursor, observation):
    (
        _poll_id,
        _item_index,
        _device_id,
        gtfs_trip_id,
        gtfs_file_version,
        service_date,
        observed_at,
        latitude,
        longitude,
        _is_valid,
    ) = observation

    # Continue after the last recorded stop and accept a scheduled stop only when
    # the bus is within the arrival radius; the recorded sequence drives map stop labels.
    cursor.execute(
        """
        WITH last_arrival AS (
            SELECT COALESCE(MAX(stop_sequence), -1) AS stop_sequence
            FROM silver.observed_stop_arrival
            WHERE gtfs_trip_id = %s
              AND gtfs_file_version = %s
              AND service_date = %s
        ), candidates AS (
            SELECT
                stop_time.stop_id,
                stop_time.stop_sequence,
                route.route_short_name AS line_no,
                stop.stop_name,
                (%s::date + stop_time.arrival_offset_seconds * interval '1 second')
                    AT TIME ZONE 'Europe/Tallinn' AS scheduled_arrival,
                6371000 * acos(LEAST(1.0, GREATEST(-1.0,
                    sin(radians(%s))
                        * sin(radians(stop.stop_lat))
                    + cos(radians(%s))
                        * cos(radians(stop.stop_lat))
                    * cos(
                        radians(stop.stop_lon)
                        - radians(%s)
                    )
                ))) AS distance_meters
            FROM silver.silver_historical_stop_times AS stop_time
            JOIN silver.silver_historical_stops AS stop
                ON stop.stop_id = stop_time.stop_id
                AND stop.file_version = stop_time.file_version
            JOIN silver.silver_historical_trips AS trip
                ON trip.trip_id = stop_time.trip_id
                AND trip.file_version = stop_time.file_version
            LEFT JOIN silver.silver_historical_routes AS route
                ON route.route_id = trip.route_id
                AND route.file_version = trip.file_version
            CROSS JOIN last_arrival
            WHERE stop_time.file_version = %s
              AND stop_time.trip_id = %s
              AND stop_time.stop_sequence > last_arrival.stop_sequence
        )
        SELECT stop_id, stop_sequence, line_no, stop_name, scheduled_arrival, distance_meters
        FROM candidates
        WHERE distance_meters <= %s
        ORDER BY distance_meters, stop_sequence
        LIMIT 1
        """,
        (
            gtfs_trip_id,
            gtfs_file_version,
            service_date,
            service_date,
            latitude,
            latitude,
            longitude,
            gtfs_file_version,
            gtfs_trip_id,
            STOP_RADIUS_METERS,
        ),
    )
    return cursor.fetchone()


def mark_processed(cursor, poll_id, item_index, outcome, arrival_id=None) -> None:
    cursor.execute(
        """
        INSERT INTO silver.stop_event_processing (
            source_poll_id, source_item_index, outcome, arrival_id
        )
        VALUES (%s, %s, %s, %s)
        """,
        (poll_id, item_index, outcome, arrival_id),
    )


def process_observation(connection, observation) -> str:
    (
        poll_id,
        item_index,
        device_id,
        gtfs_trip_id,
        gtfs_file_version,
        service_date,
        observed_at,
        _latitude,
        _longitude,
        is_valid,
    ) = observation

    with connection:
        with connection.cursor() as cursor:
            if not is_valid:
                mark_processed(cursor, poll_id, item_index, "invalid_observation")
                return "invalid_observation"

            if not gtfs_file_version:
                gtfs_file_version = gtfs_file_version_at(cursor, observed_at)
                if not gtfs_file_version:
                    mark_processed(cursor, poll_id, item_index, "invalid_observation")
                    return "invalid_observation"
                cursor.execute(
                    """
                    UPDATE silver.vehicle_observation
                    SET gtfs_file_version = %s
                    WHERE source_poll_id = %s
                      AND source_item_index = %s
                    """,
                    (gtfs_file_version, poll_id, item_index),
                )
                observation = (
                    poll_id,
                    item_index,
                    device_id,
                    gtfs_trip_id,
                    gtfs_file_version,
                    service_date,
                    observed_at,
                    _latitude,
                    _longitude,
                    is_valid,
                )

            if not service_is_active(
                cursor, gtfs_trip_id, gtfs_file_version, service_date
            ):
                mark_processed(cursor, poll_id, item_index, "inactive_service")
                return "inactive_service"

            candidate = closest_future_stop(cursor, observation)
            if candidate is None:
                mark_processed(cursor, poll_id, item_index, "no_stop_within_radius")
                return "no_stop_within_radius"

            (
                stop_id,
                stop_sequence,
                line_no,
                stop_name,
                scheduled_arrival,
                distance_meters,
            ) = candidate
            # Persist one confirmed arrival per trip, date, and stop sequence;
            # repeated vehicle samples at the same stop must not duplicate it.
            cursor.execute(
                """
                INSERT INTO silver.observed_stop_arrival (
                    source_poll_id, source_item_index, device_id, gtfs_trip_id,
                    gtfs_file_version, line_no,
                    service_date, stop_id, stop_name, stop_sequence, scheduled_arrival,
                    actual_arrival, exact_delay, delay_minutes, distance_meters
                )
                VALUES (
                    %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s,
                    %s - %s,
                    GREATEST(
                        0,
                        -- Preserve signed exact_delay; clamp displayed delay minutes
                        -- at zero so early arrivals aren't counted as negative delay.
                        FLOOR(EXTRACT(EPOCH FROM (%s - %s)) / 60)::integer
                    ),
                    %s
                )
                ON CONFLICT (gtfs_trip_id, service_date, stop_sequence) DO NOTHING
                RETURNING arrival_id
                """,
                (
                    poll_id,
                    item_index,
                    device_id,
                    gtfs_trip_id,
                    gtfs_file_version,
                    line_no,
                    service_date,
                    stop_id,
                    stop_name,
                    stop_sequence,
                    scheduled_arrival,
                    observed_at,
                    observed_at,
                    scheduled_arrival,
                    observed_at,
                    scheduled_arrival,
                    distance_meters,
                ),
            )
            row = cursor.fetchone()
            if row is None:
                mark_processed(cursor, poll_id, item_index, "arrival_already_recorded")
                return "arrival_already_recorded"

            mark_processed(cursor, poll_id, item_index, "arrival_recorded", row[0])
            return "arrival_recorded"


def run_once(connection) -> int:
    processed_count = 0
    for observation in unprocessed_observations(connection):
        outcome = process_observation(connection, observation)
        processed_count += 1
        logger.info(
            "Processed observation %s/%s (%s)",
            observation[0],
            observation[1],
            outcome,
        )
    return processed_count


def main() -> None:
    if FACT_GENERATOR_INTERVAL_SECONDS <= 0:
        raise ValueError("FACT_GENERATOR_INTERVAL_SECONDS must be greater than zero")
    if FACT_GENERATOR_BATCH_SIZE <= 0:
        raise ValueError("FACT_GENERATOR_BATCH_SIZE must be greater than zero")
    if STOP_RADIUS_METERS <= 0:
        raise ValueError("STOP_RADIUS_METERS must be greater than zero")

    connection = postgres_connection()
    try:
        logger.info(
            "Starting stop-event generator; interval=%s seconds, radius=%s metres",
            FACT_GENERATOR_INTERVAL_SECONDS,
            STOP_RADIUS_METERS,
        )
        while True:
            try:
                if connection.closed:
                    logger.warning("Reconnecting to PostgreSQL...")
                    connection = postgres_connection()
                processed_count = run_once(connection)
                if processed_count:
                    logger.info("Processed %s observations", processed_count)
            except psycopg2.OperationalError:
                logger.exception("PostgreSQL connection lost; will reconnect")
                if not connection.closed:
                    connection.close()
            except Exception:
                logger.exception("Could not generate stop-arrival facts")
                if not connection.closed:
                    connection.rollback()
            time.sleep(FACT_GENERATOR_INTERVAL_SECONDS)
    finally:
        connection.close()


if __name__ == "__main__":
    try:
        main()
    except KeyboardInterrupt:
        logger.info("Stop-event generator stopped")
