from __future__ import annotations

import csv
import os
from datetime import datetime, timedelta
from pathlib import Path

import psycopg2
from airflow.decorators import dag, task
from airflow.models.param import Param
from airflow.operators.python import get_current_context

STOPS_FILE = os.getenv("STOPS_FILE", "/opt/airflow/data/raw/stops.txt")
REQUIRED_COLUMNS = {"stop_id", "stop_name", "stop_lat", "stop_lon"}
BATCH_SIZE = 1000


def is_in_estonia(latitude: float, longitude: float) -> bool:
    return 57.5 <= latitude <= 59.7 and 21.7 <= longitude <= 28.3


@dag(
    dag_id="ingest_stops",
    start_date=datetime(2026, 1, 1),
    schedule=None,
    catchup=False,
    is_paused_upon_creation=False,
    params={
        "file_path": Param(STOPS_FILE, type="string"),
        "file_version": Param("manual", type="string"),
    },
    default_args={"retries": 1, "retry_delay": timedelta(minutes=5)},
    tags=["bronze", "stops"],
)
def ingest_stops():
    @task
    def extract() -> str:
        context = get_current_context()
        dag_run = context.get("dag_run")
        conf = dag_run.conf if dag_run and dag_run.conf else {}
        gtfs_path = conf.get("gtfs_path")
        path = Path(gtfs_path) / "stops.txt" if gtfs_path else Path(
            context["params"]["file_path"]
        )
        if not path.exists():
            raise FileNotFoundError(path)
        return str(path)

    @task
    def quality_check(file_path: str) -> int:
        valid_rows = 0
        seen_ids: set[str] = set()
        with Path(file_path).open(encoding="utf-8-sig", newline="") as source:
            reader = csv.DictReader(source)
            missing = REQUIRED_COLUMNS - set(reader.fieldnames or [])
            if missing:
                raise ValueError(f"Missing required stops.txt columns: {sorted(missing)}")

            for row_number, row in enumerate(reader, start=2):
                stop_id = (row.get("stop_id") or "").strip()
                stop_name = (row.get("stop_name") or "").strip()
                if not stop_id or not stop_name:
                    raise ValueError(f"Missing stop ID or name at CSV row {row_number}")
                if stop_id in seen_ids:
                    raise ValueError(f"Duplicate stop ID at CSV row {row_number}: {stop_id}")
                seen_ids.add(stop_id)
                try:
                    latitude = float(row["stop_lat"])
                    longitude = float(row["stop_lon"])
                except (TypeError, ValueError) as error:
                    raise ValueError(
                        f"Invalid coordinates at CSV row {row_number}: {stop_id}"
                    ) from error
                if is_in_estonia(latitude, longitude):
                    valid_rows += 1

        if not valid_rows:
            raise ValueError("No valid stops found")
        print(f"Quality check passed for {valid_rows} stops")
        return valid_rows

    @task
    def load(file_path: str, expected_count: int) -> None:
        context = get_current_context()
        dag_run = context.get("dag_run")
        conf = dag_run.conf if dag_run and dag_run.conf else {}
        file_version = conf.get("gtfs_version") or context["params"]["file_version"]

        connection = psycopg2.connect(
            host=os.environ["GTFS_DB_HOST"],
            port=os.environ["GTFS_DB_PORT"],
            dbname=os.environ["GTFS_DB_NAME"],
            user=os.environ["GTFS_DB_USER"],
            password=os.environ["GTFS_DB_PASSWORD"],
        )
        try:
            with connection, connection.cursor() as cursor:
                cursor.execute("CREATE SCHEMA IF NOT EXISTS bronze")
                cursor.execute(
                    """
                    CREATE TABLE IF NOT EXISTS bronze.raw_stops (
                        stop_id TEXT NOT NULL,
                        stop_name TEXT NOT NULL,
                        stop_lat DOUBLE PRECISION NOT NULL,
                        stop_lon DOUBLE PRECISION NOT NULL,
                        stop_area TEXT,
                        is_active BOOLEAN NOT NULL DEFAULT TRUE,
                        file_version TEXT NOT NULL,
                        loaded_at TIMESTAMPTZ NOT NULL DEFAULT now(),
                        PRIMARY KEY (stop_id, file_version)
                    )
                    """
                )
                cursor.execute(
                    "DELETE FROM bronze.raw_stops WHERE file_version = %s",
                    (file_version,),
                )

                insert_sql = """
                    INSERT INTO bronze.raw_stops (
                        stop_id, stop_name, stop_lat, stop_lon, stop_area, file_version
                    ) VALUES (%s, %s, %s, %s, %s, %s)
                """
                batch = []
                loaded_count = 0
                with Path(file_path).open(encoding="utf-8-sig", newline="") as source:
                    for row in csv.DictReader(source):
                        latitude = float(row["stop_lat"])
                        longitude = float(row["stop_lon"])
                        if not is_in_estonia(latitude, longitude):
                            continue
                        batch.append((
                            row["stop_id"].strip(),
                            row["stop_name"].strip(),
                            latitude,
                            longitude,
                            row.get("stop_area"),
                            file_version,
                        ))
                        if len(batch) == BATCH_SIZE:
                            cursor.executemany(insert_sql, batch)
                            loaded_count += len(batch)
                            batch.clear()
                    if batch:
                        cursor.executemany(insert_sql, batch)
                        loaded_count += len(batch)

                if loaded_count != expected_count:
                    raise ValueError(
                        f"CSV changed after quality check: expected {expected_count}, "
                        f"loaded {loaded_count}"
                    )
        finally:
            connection.close()
        print(f"Loaded {loaded_count} stops for GTFS version {file_version}")

    file_path = extract()
    load(file_path, quality_check(file_path))


ingest_stops()
