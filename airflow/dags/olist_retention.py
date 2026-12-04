"""Daily right-to-erasure and retention job (ADR 0005), in batch and CDC mode alike.

    erase_and_vacuum   olist.retention: hard-deleted keys past the grace period are
                       logged and purged from Bronze, old quarantined events dropped,
                       Bronze vacuumed

It writes Bronze only, never DuckDB, so it does not compete with the pipeline DAG
for the single DuckDB writer. Silver and the snapshot are cleaned by the purge_erased
post-hook on the pipeline's next dbt run. Retries cover a commit conflict with the
streaming job, which appends to the same Delta tables.
"""

from datetime import datetime, timedelta

from airflow.providers.standard.operators.bash import BashOperator
from airflow.sdk import dag
from alerts import notify_failure

PROJECT = "/opt/project"
VENV = "/opt/project-venv/bin"


@dag(
    dag_id="olist_retention",
    schedule="30 2 * * *",  # 02:30 UTC, outside the busiest simulator hours
    start_date=datetime(2026, 1, 1),
    catchup=False,
    max_active_runs=1,
    default_args={
        "retries": 2,
        "retry_delay": timedelta(minutes=10),
        "on_failure_callback": notify_failure,
    },
    tags=["olist", "privacy"],
)
def olist_retention():
    BashOperator(
        task_id="erase_and_vacuum",
        bash_command=f"cd {PROJECT} && PYTHONPATH={PROJECT}/src {VENV}/python -m olist.retention",
    )


olist_retention()
