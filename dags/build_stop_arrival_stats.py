"""Refresh the Gold stop-arrival reporting mart from live Silver events."""

from datetime import datetime

from airflow.decorators import dag
from airflow.operators.bash import BashOperator


@dag(
    dag_id="build_stop_arrival_stats",
    start_date=datetime(2026, 1, 1),
    schedule="*/5 * * * *",
    catchup=False,
    max_active_runs=1,
    tags=["gold", "stop-arrivals"],
)
def build_stop_arrival_stats():
    BashOperator(
        task_id="build_stats",
        bash_command=(
            "mkdir -p /tmp/dbt_logs /tmp/dbt_target && cd /dbt && "
            "dbt run --log-path /tmp/dbt_logs --target-path /tmp/dbt_target "
            "--select stop_arrival_stats"
        ),
    )


build_stop_arrival_stats()
