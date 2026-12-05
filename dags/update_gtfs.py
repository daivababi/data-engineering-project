from airflow.decorators import dag, task
from airflow.operators.empty import EmptyOperator
from airflow.operators.bash import BashOperator
from airflow.operators.trigger_dagrun import TriggerDagRunOperator
from datetime import datetime
from airflow.exceptions import AirflowSkipException
from pathlib import Path
import os
import requests
import psycopg2
import zipfile
import json
import hashlib
import re
import shutil

GTFS_VERSIONS_DIR = Path("/opt/airflow/data/gtfs_versions")
RAW_FALLBACK_DIR = Path("/opt/airflow/data/raw")

GTFS_URL = "https://eu-gtfs.remix.com/tartu.zip"
LAST_MODIFIED_FILE = Path("/opt/airflow/data/gtfs_versions/last_modified.txt")
CURRENT_VERSION_FILE = GTFS_VERSIONS_DIR / "current_gtfs.json"
ZIP_PATH = Path("/tmp/tartu_gtfs.zip")


def db_connection():
    return psycopg2.connect(
        host=os.environ["GTFS_DB_HOST"],
        port=os.environ["GTFS_DB_PORT"],
        dbname=os.environ["GTFS_DB_NAME"],
        user=os.environ["GTFS_DB_USER"],
        password=os.environ["GTFS_DB_PASSWORD"],
    )



@dag(
    dag_id="update_gtfs",
    start_date=datetime(2026, 1, 1),
    schedule="@daily",
    catchup=False,
    is_paused_upon_creation=False,
    tags=["gtfs"],
)
def update_gtfs():

    @task
    def ensure_feed_run_schema():
        """Create the GTFS version ledger and bootstrap pre-ledger data once."""
        with db_connection() as connection, connection.cursor() as cursor:
            cursor.execute("CREATE SCHEMA IF NOT EXISTS bronze")
            cursor.execute("""
                CREATE TABLE IF NOT EXISTS bronze.gtfs_feed_run (
                    file_version TEXT PRIMARY KEY,
                    downloaded_at TIMESTAMPTZ NOT NULL,
                    source_url TEXT NOT NULL,
                    last_modified TEXT,
                    source_type TEXT NOT NULL,
                    source_path TEXT NOT NULL,
                    is_current BOOLEAN NOT NULL DEFAULT FALSE,
                    activated_at TIMESTAMPTZ
                )
            """)
            cursor.execute(
                "CREATE UNIQUE INDEX IF NOT EXISTS gtfs_feed_run_one_current "
                "ON bronze.gtfs_feed_run (is_current) WHERE is_current"
            )
            cursor.execute("""
                UPDATE bronze.gtfs_feed_run
                SET activated_at = '-infinity'::timestamptz
                WHERE source_type = 'legacy_bootstrap'
            """)
            cursor.execute("SELECT COUNT(*) FROM bronze.gtfs_feed_run")
            has_feed_runs = cursor.fetchone()[0] > 0

            if not has_feed_runs and CURRENT_VERSION_FILE.exists():
                version_info = json.loads(CURRENT_VERSION_FILE.read_text())
                version = version_info.get("version")
                path = version_info.get("path")
                if isinstance(version, str) and isinstance(path, str):
                    cursor.execute("""
                        INSERT INTO bronze.gtfs_feed_run (
                            file_version, downloaded_at, source_url, source_type,
                            source_path, is_current, activated_at
                        )
                        VALUES (
                            %s, now(), %s, 'legacy_bootstrap', %s, TRUE,
                            '-infinity'::timestamptz
                        )
                    """, (version, GTFS_URL, path))
                    print(f"Bootstrapped existing GTFS version {version}")

    @task
    def check_source():
        try:
            response = requests.head(GTFS_URL, timeout=30)
            response.raise_for_status()
            print(f"Source OK: {response.status_code}")
            return True

        except requests.RequestException:
            print("GTFS source unavailable")
            return False

    @task
    def check_if_changed(source_available):
        GTFS_VERSIONS_DIR.mkdir(parents=True, exist_ok=True)

        # A clean checkout contains a GTFS snapshot that matches the Mongo seed
        # fixture.  Register and ingest it first, so historical seed events are
        # resolved against the schedule that was valid when they were recorded.
        with db_connection() as connection, connection.cursor() as cursor:
            cursor.execute("SELECT COUNT(*) FROM bronze.gtfs_feed_run")
            has_feed_runs = cursor.fetchone()[0] > 0
        if not has_feed_runs:
            print("No GTFS version recorded; bootstrapping repository GTFS data")
            return {"action": "seed_bootstrap"}

        if not source_available:
            if CURRENT_VERSION_FILE.exists():
                print("GTFS source unavailable, using last known version") 
                return {"action": "skip"}
            print("GTFS source unavailable and no previous version found, using fallback raw data")
            return {"action": "fallback"}

        response = requests.head(GTFS_URL, timeout=30)
        response.raise_for_status()
        new_last_modified = response.headers.get("Last-Modified")
        print(f"Current Last-Modified: {new_last_modified}")

        if LAST_MODIFIED_FILE.exists():

            old_last_modified = LAST_MODIFIED_FILE.read_text().strip()
            print(f"Previous Last-Modified: {old_last_modified}")

            current_version = None
            current_source_type = None
            if CURRENT_VERSION_FILE.exists():
                current_version_info = json.loads(CURRENT_VERSION_FILE.read_text())
                current_version = current_version_info.get("version")
                # Versions created before source_type was added were downloads.
                current_source_type = current_version_info.get(
                    "source_type", "download"
                )
            has_content_version = (
                isinstance(current_version, str)
                and re.fullmatch(r"[0-9a-f]{64}", current_version) is not None
            )

            if (
                old_last_modified == new_last_modified
                and new_last_modified is not None
                and has_content_version
                and current_source_type == "download"
            ):
                print("GTFS has not changed")
                return {"action": "skip"}

        print("GTFS has changed or this is the first download")

        return {"action": "download", "last_modified": new_last_modified}

    @task
    def download_and_extract_gtfs(result):

        if result["action"] == "skip":

            print("Skipping download")

            raise AirflowSkipException(
                "GTFS has not changed"
            )

        if result["action"] in {"seed_bootstrap", "fallback"}:
            files = sorted(RAW_FALLBACK_DIR.glob("*.txt"))
            if not files:
                raise Exception("No fallback GTFS files found")

            source_type = result["action"]
            digest = hashlib.sha256(f"{source_type}\0".encode("utf-8"))
            for file in files:
                digest.update(file.name.encode("utf-8"))
                digest.update(b"\0")
                digest.update(file.read_bytes())
                digest.update(b"\0")
            version = digest.hexdigest()
            version_dir = GTFS_VERSIONS_DIR / version
            version_dir.mkdir(parents=True, exist_ok=True)

            for file in files:
                shutil.copy(file, version_dir / file.name)
            last_modified = None
        else:
            response = requests.get(GTFS_URL, timeout=120)
            response.raise_for_status()

            archive_bytes = response.content
            version = hashlib.sha256(archive_bytes).hexdigest()
            version_dir = GTFS_VERSIONS_DIR / version
            version_dir.mkdir(parents=True, exist_ok=True)
            ZIP_PATH.write_bytes(archive_bytes)

            print(f"Downloaded {len(archive_bytes)} bytes")

            with zipfile.ZipFile(ZIP_PATH, "r") as archive:
                 archive.extractall(version_dir)
            if not list(version_dir.glob("*.txt")):
                raise Exception("No GTFS .txt files found in the downloaded zip")
            
            source_type = "download"
            last_modified = result.get("last_modified")

        metadata = {
            "version": version,
            "downloaded_at": datetime.now().isoformat(),
            "source_url": GTFS_URL,
            "last_modified": last_modified,
            "source_type": source_type
        }

        (version_dir / "metadata.json").write_text(
            json.dumps(metadata, indent=2)
        )
        if last_modified is not None:
            LAST_MODIFIED_FILE.write_text(last_modified)
        version_info = {
            "version": version,
            "path": str(version_dir),
            "source_type": source_type,
        }
        CURRENT_VERSION_FILE.write_text(json.dumps(version_info, indent=2))
        print(f"GTFS extracted to {version_dir}")

        print("Files after extraction:")
        print(list(version_dir.glob("*")))
        return version_info

    @task
    def record_downloaded_version(version_info):
        metadata = json.loads(
            (Path(version_info["path"]) / "metadata.json").read_text()
        )
        with db_connection() as connection, connection.cursor() as cursor:
            cursor.execute("""
                INSERT INTO bronze.gtfs_feed_run (
                    file_version, downloaded_at, source_url, last_modified,
                    source_type, source_path
                )
                VALUES (%s, %s, %s, %s, %s, %s)
                ON CONFLICT (file_version) DO UPDATE SET
                    downloaded_at = EXCLUDED.downloaded_at,
                    source_url = EXCLUDED.source_url,
                    last_modified = EXCLUDED.last_modified,
                    source_type = EXCLUDED.source_type,
                    source_path = EXCLUDED.source_path
            """, (
                metadata["version"],
                metadata["downloaded_at"],
                metadata["source_url"],
                metadata["last_modified"],
                metadata["source_type"],
                version_info["path"],
            ))

    @task
    def activate_version(version_info):
        bootstrap = version_info.get("source_type") == "seed_bootstrap"
        with db_connection() as connection, connection.cursor() as cursor:
            cursor.execute(
                "UPDATE bronze.gtfs_feed_run SET is_current = FALSE "
                "WHERE is_current"
            )
            cursor.execute("""
                UPDATE bronze.gtfs_feed_run
                SET is_current = TRUE,
                    activated_at = CASE
                        WHEN %s THEN '-infinity'::timestamptz
                        ELSE now()
                    END
                WHERE file_version = %s
            """, (bootstrap, version_info["version"]))
            if cursor.rowcount != 1:
                raise ValueError(
                    f"Cannot activate unrecorded GTFS version {version_info['version']}"
                )

    schema = ensure_feed_run_schema()
    check = check_source()
    changed = check_if_changed(check)
    download = download_and_extract_gtfs(changed)
    recorded_version = record_downloaded_version(download)

    trigger_gtfs = TriggerDagRunOperator(
        task_id="trigger_ingest_gtfs",
        trigger_dag_id="ingest_gtfs",
        conf={
            "gtfs_version": "{{ ti.xcom_pull(task_ids='download_and_extract_gtfs')['version'] }}",
            "gtfs_path": "{{ ti.xcom_pull(task_ids='download_and_extract_gtfs')['path'] }}"
        },
        wait_for_completion=True,
    )

    trigger_stops = TriggerDagRunOperator(
        task_id="trigger_ingest_stops",
        trigger_dag_id="ingest_stops",
        conf={
            "gtfs_version": "{{ ti.xcom_pull(task_ids='download_and_extract_gtfs')['version'] }}",
            "gtfs_path": "{{ ti.xcom_pull(task_ids='download_and_extract_gtfs')['path'] }}"
        },
        wait_for_completion=True,
    )
    
    dbt_build_historical_silver = BashOperator(
        task_id="dbt_build_historical_silver",
        bash_command=(
            "mkdir -p /tmp/dbt_logs /tmp/dbt_target && cd /dbt && "
            "dbt run --log-path /tmp/dbt_logs --target-path /tmp/dbt_target "
            "--select +silver_historical_stops +silver_historical_trips "
            "+silver_historical_routes +silver_historical_service_dates"
        ),
    )

    dbt_prepare_snapshot_sources = BashOperator(
        task_id="dbt_prepare_snapshot_sources",
        bash_command=(
            "mkdir -p /tmp/dbt_logs /tmp/dbt_target && cd /dbt && "
            "dbt run --log-path /tmp/dbt_logs --target-path /tmp/dbt_target "
            "--select path:models/silver"
        ),
    )

    dbt_snapshot = BashOperator(
        task_id="dbt_snapshot",
        bash_command=(
            "mkdir -p /tmp/dbt_logs /tmp/dbt_target && cd /dbt && "
            "dbt snapshot --log-path /tmp/dbt_logs --target-path /tmp/dbt_target "
            "--select stop_snapshot trip_stop_schedule_snapshot"
        ),
    )

    dbt_build = BashOperator(
        task_id="dbt_build",
        bash_command=(
            "mkdir -p /tmp/dbt_logs /tmp/dbt_target && cd /dbt && "
            "dbt build --log-path /tmp/dbt_logs --target-path /tmp/dbt_target "
            "--threads 1 --select dim_date dim_stop dim_trip"
        ),
    )

    @task.branch
    def follow_up_after_seed_bootstrap(version_info):
        if version_info.get("source_type") == "seed_bootstrap":
            return "trigger_current_gtfs_after_seed"
        return "gtfs_update_complete"

    trigger_current_gtfs_after_seed = TriggerDagRunOperator(
        task_id="trigger_current_gtfs_after_seed",
        trigger_dag_id="update_gtfs",
        wait_for_completion=False,
    )
    gtfs_update_complete = EmptyOperator(task_id="gtfs_update_complete")

    activated_version = activate_version(download)
    schema >> check >> changed >> download >> recorded_version >> trigger_gtfs >> trigger_stops >> dbt_build_historical_silver >> activated_version >> dbt_prepare_snapshot_sources >> dbt_snapshot >> dbt_build
    dbt_build >> follow_up_after_seed_bootstrap(download) >> [
        trigger_current_gtfs_after_seed,
        gtfs_update_complete,
    ]

update_gtfs()
