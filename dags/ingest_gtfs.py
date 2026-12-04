from __future__ import annotations

import csv
import hashlib
import os
import re
from datetime import datetime
from pathlib import Path

import psycopg2
from airflow.decorators import dag, task
from psycopg2 import sql
from airflow.operators.python import get_current_context

GTFS_DIR = Path(os.getenv("GTFS_DIR", "/opt/airflow/data/raw"))
IDENTIFIER_PATTERN = re.compile(r"^[a-z][a-z0-9_]*$")
MAX_POSTGRES_IDENTIFIER_LENGTH = 63
REQUIRED_COLUMNS_BY_FILE = {
    "stops.txt": {
        "stop_id",
        "stop_name",
        "stop_lat",
        "stop_lon",
        "stop_area",
        "authority",
    },
    "routes.txt": {
        "route_id",
        "agency_id",
        "route_short_name",
        "route_long_name",
        "route_desc",
        "route_type",
        "route_color",
        "route_text_color",
        "competent_authority",
    },
    "trips.txt": {
        "trip_id",
        "route_id",
        "service_id",
        "direction_id",
        "shape_id",
        "trip_headsign",
        "trip_headsign_code",
        "trip_short_name",
        "wheelchair_accessible",
        "bikes_allowed",
        "block_id",
    },
    "stop_times.txt": {"trip_id", "stop_id", "stop_sequence", "arrival_time"},
    "calendar.txt": {
        "service_id",
        "start_date",
        "end_date",
        "monday",
        "tuesday",
        "wednesday",
        "thursday",
        "friday",
        "saturday",
        "sunday",
    },
    "calendar_dates.txt": {"service_id", "date", "exception_type"},
}


def version_from_files(files):
    digest = hashlib.sha256(b"gtfs-files-v1\0")
    for path in sorted(files, key=lambda item: item.name.lower()):
        digest.update(path.name.lower().encode("utf-8"))
        digest.update(b"\0")
        with path.open("rb") as source:
            for chunk in iter(lambda: source.read(1024 * 1024), b""):
                digest.update(chunk)
        digest.update(b"\0")
    return f"manual-{digest.hexdigest()}"


def validate_headers(path: Path):
    with path.open(encoding="utf-8-sig", newline="") as source:
        columns = next(csv.reader(source), None)

    if not columns or any(
        not column
        or not IDENTIFIER_PATTERN.fullmatch(column)
        or len(column.encode("utf-8")) > MAX_POSTGRES_IDENTIFIER_LENGTH
        for column in columns
    ):
        raise ValueError(f"Invalid or missing CSV headers in {path.name}")
    if len(columns) != len(set(columns)):
        raise ValueError(f"Duplicate CSV headers in {path.name}")

    required_columns = REQUIRED_COLUMNS_BY_FILE.get(path.name.lower(), set())
    missing_columns = required_columns - set(columns)
    if missing_columns:
        raise ValueError(
            f"{path.name} is missing columns required by Silver models: "
            f"{sorted(missing_columns)}"
        )

    reserved_columns = {"file_version", "loaded_at"}
    if path.name.lower() == "stops.txt":
        reserved_columns.add("is_active")
    conflicts = reserved_columns.intersection(columns)
    if conflicts:
        raise ValueError(
            f"GTFS headers in {path.name} conflict with ingestion metadata: "
            f"{sorted(conflicts)}"
        )
    return columns


@dag(
    dag_id="ingest_gtfs",
    start_date=datetime(2026, 1, 1),
    schedule=None,
    catchup=False,
    max_active_runs=1,
    tags=["bronze", "gtfs"],
)
def ingest_gtfs():
    @task
    def load_gtfs() -> None:
        context = get_current_context()

        dag_run = context.get("dag_run")
        conf = dag_run.conf if dag_run and dag_run.conf else {}

        gtfs_version = conf.get("gtfs_version")
        gtfs_dir = Path(conf.get("gtfs_path") or GTFS_DIR)
        if not gtfs_dir.is_dir():
            raise FileNotFoundError(f"GTFS directory does not exist: {gtfs_dir}")

        files = sorted(
            gtfs_dir.glob("*.txt"),
            key=lambda path: (path.name.lower() == "stops.txt", path.name.lower()),
        )
        if not files:
            raise FileNotFoundError(f"No GTFS .txt files found in {gtfs_dir}")

        files_by_name = {path.name.lower() for path in files}
        missing_files = set(REQUIRED_COLUMNS_BY_FILE) - files_by_name
        if missing_files:
            raise FileNotFoundError(
                f"GTFS feed is missing files required by Silver models: "
                f"{sorted(missing_files)}"
            )

        headers_by_path = {}
        for path in files:
            table_name = f"raw_{path.stem}"
            if (
                not IDENTIFIER_PATTERN.fullmatch(table_name)
                or len(table_name.encode("utf-8")) > MAX_POSTGRES_IDENTIFIER_LENGTH
            ):
                raise ValueError(f"Invalid GTFS table name from file: {path.name}")
            headers_by_path[path] = validate_headers(path)

        if gtfs_version is None:
            gtfs_version = version_from_files(files)
            print(f"No gtfs_version supplied; using content version {gtfs_version}")
        elif not isinstance(gtfs_version, str) or not gtfs_version.strip():
            raise ValueError("gtfs_version must be a non-empty string")

        conn = psycopg2.connect(
            host=os.environ["GTFS_DB_HOST"],
            port=os.environ["GTFS_DB_PORT"],
            dbname=os.environ["GTFS_DB_NAME"],
            user=os.environ["GTFS_DB_USER"],
            password=os.environ["GTFS_DB_PASSWORD"],
        )
        try:
            with conn, conn.cursor() as cur:
                cur.execute("CREATE SCHEMA IF NOT EXISTS bronze")

                for path in files:
                    table_name = f"raw_{path.stem}"
                    columns = headers_by_path[path]

                    table = sql.Identifier("bronze", table_name)
                    stage = sql.Identifier(f"stage_{table_name}")

                    column_definitions = sql.SQL(", ").join(
                        sql.SQL("{} TEXT").format(sql.Identifier(column)) for column in columns
                    )
                    cur.execute(
                        sql.SQL("CREATE TABLE IF NOT EXISTS {} ({})").format(
                            table, column_definitions
                        )
                    )

                    cur.execute(
                        """
                        SELECT column_name, data_type
                        FROM information_schema.columns
                        WHERE table_schema = %s AND table_name = %s
                        """,
                        ("bronze", table_name),
                    )
                    existing_types = dict(cur.fetchall())
                    for column in columns:
                        if column not in existing_types:
                            cur.execute(
                                sql.SQL(
                                    "ALTER TABLE {} ADD COLUMN {} TEXT"
                                ).format(table, sql.Identifier(column))
                            )
                        elif existing_types[column] != "text":
                            cur.execute(
                                sql.SQL(
                                    "ALTER TABLE {} ALTER COLUMN {} TYPE TEXT "
                                    "USING {}::TEXT"
                                ).format(
                                    table,
                                    sql.Identifier(column),
                                    sql.Identifier(column),
                                )
                            )

                    cur.execute(
                        sql.SQL(
                            "ALTER TABLE {} ADD COLUMN IF NOT EXISTS "
                            "file_version TEXT"
                        ).format(table)
                    )
                    if table_name == "raw_stops":
                        cur.execute(
                            sql.SQL(
                                "ALTER TABLE {} ADD COLUMN IF NOT EXISTS "
                                "is_active BOOLEAN NOT NULL DEFAULT TRUE"
                            ).format(table)
                        )

                    index_suffix = hashlib.sha256(
                        table_name.encode("utf-8")
                    ).hexdigest()[:16]
                    cur.execute(
                        sql.SQL("CREATE INDEX IF NOT EXISTS {} ON {} ({})").format(
                            sql.Identifier(f"idx_bronze_version_{index_suffix}"),
                            table,
                            sql.Identifier("file_version"),
                        )
                    )
                    cur.execute(
                        sql.SQL(
                            "ALTER TABLE {} ADD COLUMN IF NOT EXISTS "
                            "loaded_at TIMESTAMPTZ NOT NULL DEFAULT now()"
                        ).format(table)
                    )
                    cur.execute(
                        sql.SQL(
                            "CREATE TEMP TABLE {} ({}) ON COMMIT DROP"
                        ).format(stage, column_definitions)
                    )
                    copy_statement = sql.SQL(
                        "COPY {} ({}) FROM STDIN WITH (FORMAT CSV, HEADER TRUE)"
                    ).format(
                        stage,
                        sql.SQL(", ").join(
                            sql.Identifier(column) for column in columns
                        ),
                    )
                    with path.open(
                        encoding="utf-8-sig", newline=""
                    ) as source:
                        cur.copy_expert(
                            copy_statement.as_string(conn), source
                        )
                    cur.execute(
                        sql.SQL(
                            "DELETE FROM {} WHERE file_version = %s"
                        ).format(table),
                        (gtfs_version,),
                    )
                    insert_columns = sql.SQL(", ").join(
                        [sql.Identifier(column) for column in columns]
                        + [sql.Identifier("file_version")]
                    )

                    select_columns = sql.SQL(", ").join(
                        sql.Identifier(column) for column in columns
                    )

                    insert_statement = sql.SQL(
                        "INSERT INTO {} ({}) SELECT {}, %s FROM {}"
                    ).format(
                        table,
                        insert_columns,
                        select_columns,
                        stage,
                    )

                    cur.execute(insert_statement, (gtfs_version,))

                    print(f"Loaded {cur.rowcount} rows into bronze.{table_name}, version {gtfs_version}")
        finally:
            conn.close()

    load_gtfs()

ingest_gtfs()
