import os
import time
from datetime import datetime

from airflow.decorators import dag, task
from airflow.operators.bash import BashOperator


@dag(
    dag_id="refresh_gold",
    start_date=datetime(2026, 1, 1),
    schedule="@hourly",
    catchup=False,
    max_active_runs=1,
    tags=["dbt", "gold"],
)
def refresh_gold():
    @task
    def wait_for_gold_inputs():
        import psycopg2

        relations = (
            "silver.observed_stop_arrival",
            "gold.stop_snapshot",
            "gold.trip_snapshot",
        )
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
                    placeholders = ", ".join(
                        "to_regclass(%s) IS NOT NULL" for _ in relations
                    )
                    cursor.execute(f"SELECT {placeholders}", relations)
                    ready = all(cursor.fetchone())
            finally:
                connection.close()

            if ready:
                return

            remaining = deadline - time.monotonic()
            if remaining <= 0:
                raise TimeoutError(
                    "Timed out waiting for observed arrivals and GTFS snapshots"
                )
            time.sleep(min(5, remaining))

    build_gold = BashOperator(
        task_id="dbt_build_gold",
        bash_command=(
            "mkdir -p /tmp/dbt_logs /tmp/dbt_target && cd /dbt && "
            "dbt build --log-path /tmp/dbt_logs "
            "--target-path /tmp/dbt_target --select path:models/gold"
        ),
    )
    wait_for_gold_inputs() >> build_gold


refresh_gold()
