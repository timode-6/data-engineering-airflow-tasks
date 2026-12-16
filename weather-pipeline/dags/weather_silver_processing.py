"""manual airflow 3 workflow for one location and one UTC hour"""

import os
from datetime import UTC, datetime, timedelta

from airflow.sdk import Param, dag, get_current_context, task

BACKEND = os.getenv("WEATHER_BACKEND", "local")
if BACKEND not in {"local", "gcp"}:
    raise ValueError("WEATHER_BACKEND must be local or gcp")


@dag(
    dag_id="weather_silver_processing",
    schedule=None,
    catchup=False,
    start_date=datetime(2025, 1, 1, tzinfo=UTC),
    max_active_runs=1,
    params={"source_path": Param(None, type=["null", "string"], title="Bronze hour prefix")},
    default_args={"retries": 1, "retry_delay": timedelta(seconds=20)},
)
def weather_silver_processing():
    @task
    def resolve_hour():
        from weather_processing.local_silver import BRONZE, source_prefix

        context = get_current_context()
        started = context["dag_run"].start_date.astimezone(UTC)
        path = (context["params"]["source_path"] or "").strip()
        if not path:
            location = os.getenv("WEATHER_LOCATION", "minsk")
            path = f"{BRONZE}{location}/{started - timedelta(hours=1):%Y/%m/%d/%H}/"
        return {"prefix": source_prefix(path, started), "started": started.isoformat()}

    @task
    def write_silver(hour):
        started = datetime.fromisoformat(hour["started"])
        prefix = hour["prefix"]
        if BACKEND == "local":
            from weather_processing.airflow_local import write_hour

            return write_hour(prefix, started)

        from airflow.providers.google.cloud.hooks.gcs import GCSHook

        from weather_processing.local_silver import process_hour, silver_key

        hook = GCSHook(impersonation_chain=os.environ["WEATHER_ACCOUNT"])
        bucket = hook.get_conn().bucket(os.environ["WEATHER_BUCKET"])
        key = silver_key(prefix, started)
        if bucket.blob(key).exists():
            return f"gs://{bucket.name}/{key}"
        return process_hour(bucket, prefix, started)

    @task
    def load_gold(uri):
        from weather_processing.airflow_local import append_hour

        return append_hour(uri)

    silver = write_silver(resolve_hour())
    if BACKEND == "local":
        load_gold(silver)
    else:
        from airflow.providers.google.cloud.operators.bigquery import BigQueryInsertJobOperator

        project, dataset, table = os.environ["WEATHER_TABLE"].split(".")
        load = BigQueryInsertJobOperator(
            task_id="load_gold",
            project_id=project,
            location=os.environ["WEATHER_REGION"],
            impersonation_chain=os.environ["WEATHER_ACCOUNT"],
            force_rerun=False,
            # Airflow appends a configuration hash that includes this run's Silver URI.
            job_id="weather_load",
            reattach_states={"PENDING", "RUNNING"},
            deferrable=False,
            configuration={
                "load": {
                    "sourceUris": ["{{ ti.xcom_pull(task_ids='write_silver') }}"],
                    "destinationTable": {
                        "projectId": project,
                        "datasetId": dataset,
                        "tableId": table,
                    },
                    "sourceFormat": "CSV",
                    "skipLeadingRows": 1,
                    "autodetect": False,
                    "createDisposition": "CREATE_NEVER",
                    "writeDisposition": "WRITE_APPEND",
                }
            },
        )
        silver >> load


weather_silver_processing()
