#!/usr/bin/env python3

"""Continuously copy validated Ridango vehicle observations from MongoDB to PostgreSQL."""

from __future__ import annotations

import logging
import math
import os
import re
import time
from datetime import date, datetime
from typing import Any

import psycopg2
from pymongo import MongoClient


HEX_SEGMENT_PATTERN = re.compile(r"^[0-9a-f]{32}$")
MONGO_URI = os.environ["MONGO_URI"]
MONGO_DATABASE = os.getenv("MONGO_DATABASE", "tartu_bus")
MONGO_COLLECTION = os.getenv("MONGO_COLLECTION", "ridango_poll_events")
POSTGRES_HOST = os.getenv("POSTGRES_HOST", "postgres")
POSTGRES_PORT = int(os.getenv("POSTGRES_PORT", "5432"))
POSTGRES_DB = os.environ["POSTGRES_DB"]
POSTGRES_USER = os.environ["POSTGRES_USER"]
POSTGRES_PASSWORD = os.environ["POSTGRES_PASSWORD"]
CLEANER_INTERVAL_SECONDS = float(os.getenv("CLEANER_INTERVAL_SECONDS", "10"))
TARTU_BBOX_MIN_LONGITUDE = float(os.getenv("TARTU_BBOX_MIN_LONGITUDE", "26.4820"))
TARTU_BBOX_MAX_LONGITUDE = float(os.getenv("TARTU_BBOX_MAX_LONGITUDE", "26.9720"))
TARTU_BBOX_MIN_LATITUDE = float(os.getenv("TARTU_BBOX_MIN_LATITUDE", "58.2871"))
TARTU_BBOX_MAX_LATITUDE = float(os.getenv("TARTU_BBOX_MAX_LATITUDE", "58.4751"))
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


def latest_cleaned_poll_id(connection) -> str | None:
    with connection.cursor() as cursor:
        cursor.execute(
            """
            SELECT source_poll_id::text
            FROM silver.vehicle_observation
            ORDER BY cleaned_at DESC
            LIMIT 1
            """
        )
        row = cursor.fetchone()
    return row[0] if row else None


def parse_text(value: Any, field: str, errors: list[str]) -> str | None:
    if not isinstance(value, str) or not value.strip():
        errors.append(f"{field} missing or invalid")
        return None
    return value.strip()


def parse_timestamp(value: Any, errors: list[str]) -> datetime | None:
    if not isinstance(value, str):
        errors.append("update_time missing or invalid")
        return None
    try:
        parsed = datetime.fromisoformat(value.replace("Z", "+00:00"))
    except ValueError:
        errors.append("update_time invalid")
        return None
    if parsed.tzinfo is None:
        errors.append("update_time has no timezone")
        return None
    return parsed


def parse_service_date(value: Any, errors: list[str]) -> date | None:
    if not isinstance(value, str):
        errors.append("service_date missing or invalid")
        return None
    try:
        return datetime.strptime(value, "%Y%m%d").date()
    except ValueError:
        errors.append("service_date invalid")
        return None


def parse_coordinate(
    value: Any, field: str, lower: float, upper: float, errors: list[str]
) -> float | None:
    if isinstance(value, bool):
        errors.append(f"{field} invalid")
        return None
    try:
        parsed = float(value)
    except (TypeError, ValueError):
        errors.append(f"{field} missing or invalid")
        return None
    if not math.isfinite(parsed) or not lower <= parsed <= upper:
        errors.append(f"{field} out of range")
        return None
    return parsed


def is_in_tartu_bounding_box(latitude: float, longitude: float) -> bool:
    return (
        TARTU_BBOX_MIN_LATITUDE <= latitude <= TARTU_BBOX_MAX_LATITUDE
        and TARTU_BBOX_MIN_LONGITUDE <= longitude <= TARTU_BBOX_MAX_LONGITUDE
    )


def extract_gtfs_trip_id(ridango_trip_id: str | None, errors: list[str]) -> str | None:
    if ridango_trip_id is None:
        return None
    if "|" not in ridango_trip_id:
        errors.append("gtfs_trip_id not present in ridango_trip_id")
        return None
    gtfs_trip_id = ridango_trip_id.rsplit("|", 1)[1].strip()
    if not gtfs_trip_id:
        errors.append("gtfs_trip_id missing")
        return None
    return gtfs_trip_id


def active_gtfs_file_version(cursor, observed_at: datetime | None) -> str | None:
    if observed_at is None:
        return None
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


def _match_in_version(
    cursor,
    gtfs_trip_id: str,
    file_version: str,
    route_short_name: str | None,
    service_date: date | None,
) -> tuple[str | None, int]:
    # 1. Exact match (handles seed data and matching feeds)
    cursor.execute(
        """
        SELECT trip_id
        FROM silver.silver_historical_trips
        WHERE trip_id = %s
        AND file_version = %s
        """,
        (gtfs_trip_id, file_version),
    )
    rows = cursor.fetchall()
    if len(rows) == 1:
        return rows[0][0], 1

    # Holiday Ridango IDs have a date-specific prefix and a provider hash that
    # differs from GTFS. Match their stable Sunday/route/run signature only when
    # the corresponding GTFS service is active on the observed service date.
    parts = gtfs_trip_id.split("-", 3)
    if len(parts) == 4 and HEX_SEGMENT_PATTERN.fullmatch(parts[2]):
        suffix_parts = parts[3].rsplit("-", 1)
        if service_date is not None and route_short_name and len(suffix_parts) == 2:
            # The hex segment is the route ID; the final segment is a feed-specific hash.
            service_day = parts[1]
            route_id = parts[2]
            trip_signature = f"{service_day}-{route_id}-{suffix_parts[0]}"
            cursor.execute(
                """
                SELECT trip.trip_id
                FROM silver.silver_historical_trips AS trip
                JOIN silver.silver_historical_routes AS route
                    ON route.route_id = trip.route_id
                    AND route.file_version = trip.file_version
                JOIN silver.silver_historical_service_dates AS service
                    ON service.service_id = trip.service_id
                    AND service.file_version = trip.file_version
                WHERE trip.file_version = %s
                  AND route.route_short_name = %s
                  AND trip.route_id = %s
                  AND service.service_date = %s
                  AND split_part(trip.trip_id, '-', 2) = %s
                  AND regexp_replace(
                        regexp_replace(trip.trip_id, '^[^-]+-', ''),
                        '-[^-]+$', ''
                      ) = %s
                """,
                (
                    file_version,
                    route_short_name,
                    route_id,
                    service_date,
                    service_day,
                    trip_signature,
                ),
            )
            candidates = cursor.fetchall()
            if len(candidates) == 1:
                return candidates[0][0], 1
            if candidates:
                return gtfs_trip_id, len(candidates)

        # Legacy Ridango fallback for feeds whose trip IDs use tartu{route}.
        candidates = []
        if route_short_name:
            candidate = f"{parts[0]}-{parts[1]}-tartu{route_short_name}-{parts[3]}"
            cursor.execute(
                """
                SELECT trip_id
                FROM silver.silver_historical_trips
                WHERE trip_id = %s
                AND file_version = %s
                """,
                (candidate, file_version),
            )
            candidates = cursor.fetchall()

        if not candidates:
            pattern = f"{parts[0]}-{parts[1]}-%-{parts[3]}"
            cursor.execute(
                """
                SELECT trip_id
                FROM silver.silver_historical_trips
                WHERE trip_id LIKE %s
                AND file_version = %s
                """,
                (pattern, file_version),
            )
            candidates = cursor.fetchall()

        if len(candidates) == 1:
            return candidates[0][0], 1
        return gtfs_trip_id, len(candidates)

    return gtfs_trip_id, len(rows)


def resolve_gtfs_trip_id(
    cursor,
    gtfs_trip_id: str | None,
    gtfs_file_version: str | None,
    route_short_name: str | None,
    service_date: date | None,
) -> tuple[str | None, str | None, int]:
    if gtfs_trip_id is None or gtfs_file_version is None:
        return gtfs_trip_id, gtfs_file_version, 0

    # Try the active feed version first
    resolved_trip_id, matches = _match_in_version(
        cursor, gtfs_trip_id, gtfs_file_version, route_short_name, service_date
    )
    if matches == 1:
        return resolved_trip_id, gtfs_file_version, 1

    # Fallback: check other recorded GTFS versions (newest first)
    cursor.execute(
        """
        SELECT file_version
        FROM bronze.gtfs_feed_run
        WHERE file_version <> %s
        ORDER BY downloaded_at DESC
        """,
        (gtfs_file_version,),
    )
    for (fallback_version,) in cursor.fetchall():
        fb_trip_id, fb_matches = _match_in_version(
            cursor,
            gtfs_trip_id,
            fallback_version,
            route_short_name,
            service_date,
        )
        if fb_matches == 1:
            return fb_trip_id, fallback_version, 1

    return gtfs_trip_id, gtfs_file_version, matches


def revalidate_recent_unmatched_observations(connection) -> int:
    """Re-match recent trip-ID failures after a GTFS schedule becomes available."""
    with connection, connection.cursor() as cursor:
        cursor.execute(
            """
            SELECT
                source_poll_id,
                source_item_index,
                gtfs_trip_id,
                gtfs_file_version,
                route_short_name,
                service_date
            FROM silver.vehicle_observation
            WHERE NOT is_valid
              AND validation_error = 'gtfs_trip_id matched 0 trips; expected 1'
              AND observed_at >= now() - interval '1 day'
              AND gtfs_trip_id IS NOT NULL
              AND gtfs_file_version IS NOT NULL
              AND route_short_name IS NOT NULL
              AND service_date IS NOT NULL
            ORDER BY cleaned_at DESC
            """
        )
        rows = cursor.fetchall()
        revalidated_count = 0

        for (
            poll_id,
            item_index,
            gtfs_trip_id,
            file_version,
            route_short_name,
            service_date,
        ) in rows:
            resolved_trip_id, resolved_version, matches = resolve_gtfs_trip_id(
                cursor,
                gtfs_trip_id,
                file_version,
                route_short_name,
                service_date,
            )
            if matches != 1:
                continue

            cursor.execute(
                """
                UPDATE silver.vehicle_observation
                SET gtfs_trip_id = %s,
                    gtfs_file_version = %s,
                    is_valid = TRUE,
                    validation_error = NULL
                WHERE source_poll_id = %s
                  AND source_item_index = %s
                  AND NOT is_valid
                  AND validation_error =
                      'gtfs_trip_id matched 0 trips; expected 1'
                """,
                (resolved_trip_id, resolved_version, poll_id, item_index),
            )
            if cursor.rowcount != 1:
                continue

            # The generator may already have marked this row invalid; let it retry
            # now that the holiday trip has a valid GTFS mapping.
            cursor.execute(
                """
                DELETE FROM silver.stop_event_processing
                WHERE source_poll_id = %s
                  AND source_item_index = %s
                  AND outcome = 'invalid_observation'
                """,
                (poll_id, item_index),
            )
            revalidated_count += 1

    return revalidated_count


def observation_values(cursor, item: Any) -> tuple[Any, ...]:
    errors: list[str] = []
    if not isinstance(item, dict):
        return (
            None, None, None, None, None, None, None, None, None,
            False, "payload item invalid",
        )

    device_id = parse_text(item.get("deviceId"), "device_id", errors)
    trip = item.get("trip") if isinstance(item.get("trip"), dict) else {}
    if not trip:
        errors.append("trip missing or invalid")
    ridango_trip_id = parse_text(trip.get("tripId"), "ridango_trip_id", errors)
    gtfs_trip_id = extract_gtfs_trip_id(ridango_trip_id, errors)
    route_short_name = parse_text(trip.get("routeShortName"), "route_short_name", errors)
    observed_at = parse_timestamp(item.get("updateTime"), errors)
    service_date = parse_service_date(trip.get("startDate"), errors)
    gtfs_file_version = active_gtfs_file_version(cursor, observed_at)
    if gtfs_file_version is None:
        errors.append("no GTFS feed active at observation time")

    position = item.get("position") if isinstance(item.get("position"), dict) else {}
    if not position:
        errors.append("position missing or invalid")
    latitude = parse_coordinate(position.get("latitude"), "latitude", -90, 90, errors)
    longitude = parse_coordinate(position.get("longitude"), "longitude", -180, 180, errors)
    if (
        latitude is not None
        and longitude is not None
        and not is_in_tartu_bounding_box(latitude, longitude)
    ):
        errors.append("coordinates outside configured Tartu bounding box")

    gtfs_trip_id, gtfs_file_version, matches = resolve_gtfs_trip_id(
        cursor, gtfs_trip_id, gtfs_file_version, route_short_name, service_date
    )
    if gtfs_trip_id is not None and matches != 1:
        errors.append(f"gtfs_trip_id matched {matches} trips; expected 1")

    is_valid = not errors
    return (
        device_id,
        observed_at,
        service_date,
        ridango_trip_id,
        gtfs_trip_id,
        gtfs_file_version,
        route_short_name,
        latitude,
        longitude,
        is_valid,
        None if is_valid else "; ".join(errors),
)


def clean_poll(connection, raw_poll: dict[str, Any]) -> int:
    poll_id = raw_poll["poll_id"]
    payload = raw_poll.get("payload")
    if not isinstance(payload, list):
        raise ValueError(f"Poll {poll_id} has a non-list payload")

    with connection:
        with connection.cursor() as cursor:
            for item_index, item in enumerate(payload):
                values = observation_values(cursor, item)
                cursor.execute(
                    """
                    INSERT INTO silver.vehicle_observation (
                        source_poll_id, source_item_index, device_id, observed_at,
                        service_date, ridango_trip_id, gtfs_trip_id, gtfs_file_version,
                        route_short_name, latitude, longitude, is_valid, validation_error
                    )
                    VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s)
                    """,
                    (poll_id, item_index, *values),
                )
    return len(payload)


def new_successful_polls(collection, last_poll_id: str | None):
    query: dict[str, Any] = {"status": "success"}
    if last_poll_id is not None:
        last_poll = collection.find_one({"poll_id": last_poll_id}, {"started_at": 1})
        if last_poll is None:
            raise RuntimeError(f"Last cleaned poll {last_poll_id} is missing from MongoDB")
        query["started_at"] = {"$gt": last_poll["started_at"]}
    return collection.find(query).sort("started_at", 1)


def gtfs_feed_is_ready(connection) -> bool:
    """Return whether an activated GTFS version and its trips are available."""
    with connection.cursor() as cursor:
        cursor.execute(
            "SELECT to_regclass('bronze.gtfs_feed_run') IS NOT NULL "
            "AND to_regclass('silver.silver_historical_trips') IS NOT NULL "
            "AND to_regclass('silver.silver_historical_routes') IS NOT NULL "
            "AND to_regclass('silver.silver_historical_service_dates') IS NOT NULL"
        )
        if not cursor.fetchone()[0]:
            return False
        cursor.execute(
            "SELECT EXISTS (SELECT 1 FROM bronze.gtfs_feed_run "
            "WHERE activated_at IS NOT NULL)"
        )
        return cursor.fetchone()[0]


def run_once(connection, collection) -> int:
    if not gtfs_feed_is_ready(connection):
        return 0

    last_poll_id = latest_cleaned_poll_id(connection)
    processed_count = 0
    for raw_poll in new_successful_polls(collection, last_poll_id):
        item_count = clean_poll(connection, raw_poll)
        processed_count += 1
        logger.info("Cleaned poll %s (%s observations)", raw_poll["poll_id"], item_count)
    return processed_count


def main() -> None:
    if CLEANER_INTERVAL_SECONDS <= 0:
        raise ValueError("CLEANER_INTERVAL_SECONDS must be greater than zero")
    if not (
        TARTU_BBOX_MIN_LONGITUDE < TARTU_BBOX_MAX_LONGITUDE
        and TARTU_BBOX_MIN_LATITUDE < TARTU_BBOX_MAX_LATITUDE
    ):
        raise ValueError("Tartu bounding-box minimums must be below maximums")

    mongo_client = MongoClient(MONGO_URI)
    collection = mongo_client[MONGO_DATABASE][MONGO_COLLECTION]
    connection = postgres_connection()
    revalidated_recent_rows = False
    try:
        logger.info("Starting Ridango cleaner; interval=%s seconds", CLEANER_INTERVAL_SECONDS)
        while True:
            try:
                if connection.closed:
                    logger.warning("Reconnecting to PostgreSQL...")
                    connection = postgres_connection()
                if not revalidated_recent_rows and gtfs_feed_is_ready(connection):
                    count = revalidate_recent_unmatched_observations(connection)
                    logger.info("Revalidated %s recent Ridango observations", count)
                    revalidated_recent_rows = True
                processed_count = run_once(connection, collection)
                if processed_count:
                    logger.info("Processed %s raw poll(s)", processed_count)
            except psycopg2.OperationalError:
                logger.exception("PostgreSQL connection lost; will reconnect")
                try:
                    connection.close()
                except Exception:
                    pass
                connection = postgres_connection()
            except Exception:
                logger.exception("Could not clean or revalidate Ridango poll events")
                if not connection.closed:
                    connection.rollback()
            time.sleep(CLEANER_INTERVAL_SECONDS)
    finally:
        connection.close()


if __name__ == "__main__":
    try:
        main()
    except KeyboardInterrupt:
        logger.info("Ridango cleaner stopped")
