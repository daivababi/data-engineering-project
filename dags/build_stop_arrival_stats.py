"""Validate a bounded batch of Ridango observations and refresh Gold stop-arrival stats."""

from datetime import datetime
import os

import psycopg2
from airflow.decorators import dag, task
from airflow.operators.bash import BashOperator

# Bounded batch size to validate on each 5-minute run
BATCH_LIMIT = 500
MAX_INVALID_RATIO = 0.5  # Allow up to 50% invalid rows before failing the run


def db_connection():
    return psycopg2.connect(
        host=os.environ["GTFS_DB_HOST"],
        port=os.environ["GTFS_DB_PORT"],
        dbname=os.environ["GTFS_DB_NAME"],
        user=os.environ["GTFS_DB_USER"],
        password=os.environ["GTFS_DB_PASSWORD"],
    )


@dag(
    dag_id="build_stop_arrival_stats",
    start_date=datetime(2026, 1, 1),
    schedule="*/5 * * * *",
    catchup=False,
    max_active_runs=1,
    tags=["gold", "stop-arrival", "ridango"],
)
def build_stop_arrival_stats():
    @task
    def validate_ridango_batch() -> dict:
        """Select and validate a bounded batch of captured Ridango messages."""
        with db_connection() as conn, conn.cursor() as cur:
            cur.execute(
                """
                SELECT
                    source_poll_id,
                    source_item_index,
                    observed_at,
                    latitude,
                    longitude,
                    is_valid,
                    validation_error,
                    gtfs_trip_id,
                    gtfs_file_version
                FROM silver.vehicle_observation
                ORDER BY cleaned_at DESC
                LIMIT %s
                """,
                (BATCH_LIMIT,),
            )
            rows = cur.fetchall()

        if not rows:
            raise ValueError("No Ridango observations found in silver.vehicle_observation")

        total = len(rows)
        valid_count = 0
        invalid_count = 0
        bad_coords = 0
        missing_gtfs_ref = 0

        for (
            _poll_id,
            _item_index,
            observed_at,
            lat,
            lon,
            is_valid,
            validation_error,
            gtfs_trip_id,
            gtfs_file_version,
        ) in rows:
            if not is_valid:
                invalid_count += 1
                if not validation_error:
                    raise ValueError("Invalid Ridango row is missing validation_error")
                continue

            valid_count += 1
            if observed_at is None:
                raise ValueError("Valid Ridango row is missing observed_at")

            # Same Estonia bounding box used in ingest_stops.py
            if lat is None or lon is None or not (57.5 <= lat <= 59.7 and 21.7 <= lon <= 28.3):
                bad_coords += 1

            if not gtfs_trip_id or not gtfs_file_version:
                missing_gtfs_ref += 1

        if valid_count == 0:
            raise ValueError(f"Batch of {total} Ridango messages contained 0 valid rows")

        invalid_ratio = invalid_count / total
        if invalid_ratio > MAX_INVALID_RATIO:
            raise ValueError(
                f"Ridango invalid ratio too high: {invalid_count}/{total} ({invalid_ratio:.1%})"
            )

        if bad_coords > 0:
            raise ValueError(f"Found {bad_coords} valid Ridango rows outside Estonia bounds")

        if missing_gtfs_ref > 0:
            raise ValueError(
                f"Found {missing_gtfs_ref} valid Ridango rows missing GTFS trip/version keys"
            )

        summary = {
            "batch_size": total,
            "valid_count": valid_count,
            "invalid_count": invalid_count,
            "invalid_ratio": round(invalid_ratio, 4),
        }
        print(f"Ridango batch validation passed: {summary}")
        return summary

    # Holiday arrivals can introduce a date absent from dim_date; refresh it
    # before fact_stop_arrival applies its date foreign-key constraint.
    build_stats = BashOperator(
        task_id="build_stats",
        bash_command=(
            "mkdir -p /tmp/dbt_logs /tmp/dbt_target && cd /dbt && "
            "dbt run --log-path /tmp/dbt_logs --target-path /tmp/dbt_target "
            "--select dim_date fact_stop_arrival stop_arrival_stats"
        ),
    )

    validate_ridango_batch() >> build_stats


build_stop_arrival_stats()