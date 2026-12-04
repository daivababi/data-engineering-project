from __future__ import annotations

import hashlib
import json
import os
import shutil
import time
import zipfile
from datetime import datetime
from pathlib import Path

import requests
from airflow.decorators import dag, task
from airflow.operators.bash import BashOperator
from airflow.operators.empty import EmptyOperator
from airflow.operators.python import BranchPythonOperator
from airflow.operators.trigger_dagrun import TriggerDagRunOperator
from airflow.utils.trigger_rule import TriggerRule

GTFS_VERSIONS_DIR = Path("/opt/airflow/data/gtfs_versions")
RAW_FALLBACK_DIR = Path("/opt/airflow/data/raw")
GTFS_URL = "https://eu-gtfs.remix.com/tartu.zip"
CURRENT_VERSION_FILE = GTFS_VERSIONS_DIR / "current_gtfs.json"
ZIP_PATH = Path("/tmp/tartu_gtfs.zip")
REQUIRED_BRONZE_TABLES = (
    "raw_stops",
    "raw_routes",
    "raw_trips",
    "raw_stop_times",
    "raw_calendar",
    "raw_calendar_dates",
)


def read_cached_feed():
    if not CURRENT_VERSION_FILE.is_file():
        return None

    version_info = json.loads(CURRENT_VERSION_FILE.read_text(encoding="utf-8"))
    version = version_info.get("version")
    feed_path = version_info.get("path")
    if not isinstance(version, str) or not isinstance(feed_path, str):
        raise ValueError(f"Invalid GTFS cache metadata: {CURRENT_VERSION_FILE}")

    feed_dir = Path(feed_path)
    if (
        not feed_dir.is_dir()
        or not (feed_dir / "stops.txt").is_file()
        or not any(
            path.is_file() and path.suffix.lower() == ".txt"
            for path in feed_dir.iterdir()
        )
    ):
        return None
    return {"version": version, "path": str(feed_dir)}


def write_feed_metadata(version: str, version_dir: Path, source_type: str, last_modified):
    metadata = {
        "version": version,
        "downloaded_at": datetime.now().isoformat(),
        "source_url": GTFS_URL,
        "last_modified": last_modified,
        "source_type": source_type,
    }
    (version_dir / "metadata.json").write_text(
        json.dumps(metadata, indent=2), encoding="utf-8"
    )
    version_info = {"version": version, "path": str(version_dir)}
    CURRENT_VERSION_FILE.write_text(
        json.dumps(version_info, indent=2), encoding="utf-8"
    )
    return version_info


def branch_on_feed_change(ti):
    feed = ti.xcom_pull(task_ids="prepare_gtfs_feed")
    if not isinstance(feed, dict) or not isinstance(
        feed.get("ingestion_required"), bool
    ):
        raise ValueError("GTFS preparation did not return ingestion_required")
    version = feed.get("version")
    if not isinstance(version, str) or not version.strip():
        raise ValueError("GTFS preparation did not return a valid version")
    if feed["ingestion_required"]:
        return "trigger_ingest_gtfs"

    import psycopg2
    from psycopg2 import sql

    connection = psycopg2.connect(
        host=os.environ["POSTGRES_HOST"],
        port=os.getenv("POSTGRES_PORT", "5432"),
        dbname=os.environ["POSTGRES_DB"],
        user=os.environ["POSTGRES_USER"],
        password=os.environ["POSTGRES_PASSWORD"],
        connect_timeout=5,
    )
    try:
        with connection.cursor() as cursor:
            cursor.execute(
                "SELECT "
                + ", ".join("to_regclass(%s) IS NOT NULL" for _ in REQUIRED_BRONZE_TABLES),
                tuple(f"bronze.{table}" for table in REQUIRED_BRONZE_TABLES),
            )
            if not all(cursor.fetchone()):
                print("GTFS feed is cached, but required Bronze tables are missing")
                return "trigger_ingest_gtfs"

            for table in REQUIRED_BRONZE_TABLES:
                cursor.execute(
                    sql.SQL(
                        "SELECT EXISTS (SELECT 1 FROM {} WHERE file_version = %s)"
                    ).format(sql.Identifier("bronze", table)),
                    (version,),
                )
                if not cursor.fetchone()[0]:
                    print(
                        f"GTFS feed {version} is not fully loaded in Bronze; "
                        "running ingestion"
                    )
                    return "trigger_ingest_gtfs"
    finally:
        connection.close()

    print(f"GTFS feed {version} is already loaded in Bronze; skipping ingestion")
    return "skip_ingest_gtfs"


@dag(
    dag_id="update_gtfs",
    start_date=datetime(2026, 1, 1),
    schedule="@daily",
    catchup=False,
    max_active_runs=1,
    tags=["gtfs"],
)
def update_gtfs():
    @task
    def prepare_gtfs_feed() -> dict:
        GTFS_VERSIONS_DIR.mkdir(parents=True, exist_ok=True)
        cached_feed = read_cached_feed()

        try:
            response = requests.head(GTFS_URL, timeout=30)
            response.raise_for_status()
            last_modified = response.headers.get("Last-Modified")
        except requests.RequestException as error:
            if cached_feed:
                print(f"GTFS source unavailable; using cached feed: {error}")
                return {**cached_feed, "ingestion_required": False}
            print(f"GTFS source unavailable; trying bundled fallback feed: {error}")
            files = sorted(RAW_FALLBACK_DIR.glob("*.txt"))
            if not files:
                raise FileNotFoundError(
                    f"No cached or fallback GTFS feed found in {RAW_FALLBACK_DIR}"
                ) from error

            digest = hashlib.sha256(b"fallback\0")
            for path in files:
                digest.update(path.name.encode("utf-8"))
                digest.update(b"\0")
                digest.update(path.read_bytes())
                digest.update(b"\0")
            version = digest.hexdigest()
            version_dir = GTFS_VERSIONS_DIR / version
            version_dir.mkdir(parents=True, exist_ok=True)
            for path in files:
                shutil.copy2(path, version_dir / path.name)
            if not (version_dir / "stops.txt").is_file():
                raise FileNotFoundError(
                    f"Fallback feed is missing stops.txt in {RAW_FALLBACK_DIR}"
                )
            return {
                **write_feed_metadata(
                    version, version_dir, "fallback", last_modified=None
                ),
                "ingestion_required": True,
            }

        if cached_feed and last_modified:
            cached_metadata_path = Path(cached_feed["path"]) / "metadata.json"
            if cached_metadata_path.is_file():
                cached_metadata = json.loads(
                    cached_metadata_path.read_text(encoding="utf-8")
                )
                if (
                    cached_metadata.get("source_type") == "download"
                    and cached_metadata.get("last_modified") == last_modified
                ):
                    print(
                        "GTFS has not changed; reusing the cached feed"
                    )
                    return {**cached_feed, "ingestion_required": False}

        response = requests.get(GTFS_URL, timeout=120)
        response.raise_for_status()
        archive_bytes = response.content
        version = hashlib.sha256(archive_bytes).hexdigest()
        version_dir = GTFS_VERSIONS_DIR / version
        version_dir.mkdir(parents=True, exist_ok=True)
        ZIP_PATH.write_bytes(archive_bytes)

        with zipfile.ZipFile(ZIP_PATH, "r") as archive:
            archive.extractall(version_dir)
        if not (version_dir / "stops.txt").is_file():
            raise FileNotFoundError(
                f"Downloaded GTFS archive is missing stops.txt: {GTFS_URL}"
            )
        if not list(version_dir.glob("*.txt")):
            raise FileNotFoundError(
                f"Downloaded GTFS archive contains no .txt files: {GTFS_URL}"
            )

        print(f"GTFS feed version {version} is ready at {version_dir}")
        return {
            **write_feed_metadata(version, version_dir, "download", last_modified),
            "ingestion_required": not cached_feed or cached_feed["version"] != version,
        }

    @task
    def wait_for_observed_arrival_table():
        import psycopg2

        deadline = time.monotonic() + 300
        while True:
            connection = psycopg2.connect(
                host=os.environ["POSTGRES_HOST"],
                port=os.getenv("POSTGRES_PORT", "5432"),
                dbname=os.environ["POSTGRES_DB"],
                user=os.environ["POSTGRES_USER"],
                password=os.environ["POSTGRES_PASSWORD"],
                connect_timeout=5,
            )
            try:
                with connection.cursor() as cursor:
                    cursor.execute(
                        "SELECT to_regclass('silver.observed_stop_arrival') IS NOT NULL"
                    )
                    ready = cursor.fetchone()[0]
            finally:
                connection.close()

            if ready:
                print(
                    "Observed-arrival table exists; continuing to Gold. "
                    "Gold may be empty if no arrivals have been processed."
                )
                return

            remaining = deadline - time.monotonic()
            if remaining <= 0:
                raise TimeoutError(
                    "Timed out waiting for silver.observed_stop_arrival; "
                    "check ridango-fact-generator logs"
                )
            time.sleep(min(5, remaining))

    feed = prepare_gtfs_feed()

    choose_ingestion = BranchPythonOperator(
        task_id="branch_on_gtfs_change",
        python_callable=branch_on_feed_change,
    )

    trigger_ingestion = TriggerDagRunOperator(
        task_id="trigger_ingest_gtfs",
        trigger_dag_id="ingest_gtfs",
        conf={
            "gtfs_version": (
                "{{ ti.xcom_pull(task_ids='prepare_gtfs_feed')['version'] }}"
            ),
            "gtfs_path": (
                "{{ ti.xcom_pull(task_ids='prepare_gtfs_feed')['path'] }}"
            ),
        },
        wait_for_completion=True,
    )

    skip_ingestion = EmptyOperator(task_id="skip_ingest_gtfs")

    dbt_build_silver = BashOperator(
        task_id="dbt_build_silver",
        bash_command=(
            "mkdir -p /tmp/dbt_logs /tmp/dbt_target && cd /dbt && "
            "dbt build --log-path /tmp/dbt_logs --target-path /tmp/dbt_target "
            "--select path:models/silver"
        ),
        trigger_rule=TriggerRule.NONE_FAILED_MIN_ONE_SUCCESS,
    )
    dbt_snapshot = BashOperator(
        task_id="dbt_snapshot",
        bash_command=(
            "cd /dbt && dbt snapshot --log-path /tmp/dbt_logs "
            "--target-path /tmp/dbt_target"
        ),
    )
    wait_for_observed_arrival_table = wait_for_observed_arrival_table()
    dbt_build_gold = BashOperator(
        task_id="dbt_build_gold",
        bash_command=(
            "cd /dbt && dbt build --log-path /tmp/dbt_logs "
            "--target-path /tmp/dbt_target --select path:models/gold"
        ),
    )

    feed >> choose_ingestion
    choose_ingestion >> [trigger_ingestion, skip_ingestion]
    [trigger_ingestion, skip_ingestion] >> dbt_build_silver
    dbt_build_silver >> dbt_snapshot
    dbt_snapshot >> wait_for_observed_arrival_table >> dbt_build_gold


update_gtfs()
