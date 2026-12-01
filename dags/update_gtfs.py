from airflow.decorators import dag, task
from airflow.operators.bash import BashOperator
from airflow.operators.trigger_dagrun import TriggerDagRunOperator
from datetime import datetime
from airflow.exceptions import AirflowSkipException
from pathlib import Path
import requests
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



@dag(
    dag_id="update_gtfs",
    start_date=datetime(2026, 1, 1),
    schedule="@daily",
    catchup=False,
    tags=["gtfs"],
)
def update_gtfs():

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
            if CURRENT_VERSION_FILE.exists():
                current_version = json.loads(
                    CURRENT_VERSION_FILE.read_text()
                ).get("version")
            has_content_version = (
                isinstance(current_version, str)
                and re.fullmatch(r"[0-9a-f]{64}", current_version) is not None
            )

            if (
                old_last_modified == new_last_modified
                and new_last_modified is not None
                and has_content_version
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

        if result["action"] == "fallback":
            files = sorted(RAW_FALLBACK_DIR.glob("*.txt"))
            if not files:
                raise Exception("No fallback GTFS files found")

            digest = hashlib.sha256(b"fallback\0")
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
            source_type = "fallback"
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
            "path": str(version_dir)
        }
        CURRENT_VERSION_FILE.write_text(json.dumps(version_info, indent=2))
        print(f"GTFS extracted to {version_dir}")

        print("Files after extraction:")
        print(list(version_dir.glob("*")))
        return version_info

    @task
    def wait_for_observed_arrivals_table():
        import os
        import time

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
                return

            remaining = deadline - time.monotonic()
            if remaining <= 0:
                raise TimeoutError(
                    "Timed out waiting for silver.observed_stop_arrival; "
                    "check ridango-fact-generator logs"
                )
            time.sleep(min(5, remaining))

    check = check_source()
    changed = check_if_changed(check)
    download = download_and_extract_gtfs(changed)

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
    
    dbt_build_silver = BashOperator(
        task_id="dbt_build_silver",
        bash_command="mkdir -p /tmp/dbt_logs /tmp/dbt_target && cd /dbt && dbt build --log-path /tmp/dbt_logs --target-path /tmp/dbt_target --select path:models/silver",
    )

    dbt_snapshot = BashOperator(
        task_id="dbt_snapshot",
        bash_command="cd /dbt && dbt snapshot --log-path /tmp/dbt_logs --target-path /tmp/dbt_target --select dim_stop_snapshot",
    )

    wait_for_observed_arrivals = wait_for_observed_arrivals_table()

    dbt_build_gold = BashOperator(
        task_id="dbt_build_gold",
        bash_command="cd /dbt && dbt build --log-path /tmp/dbt_logs --target-path /tmp/dbt_target --select path:models/gold",
    )

    check >> changed >> download >> trigger_gtfs >> trigger_stops
    trigger_stops >> dbt_build_silver >> dbt_snapshot
    dbt_snapshot >> wait_for_observed_arrivals >> dbt_build_gold

update_gtfs()