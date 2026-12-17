# Airflow -> Cloud Run Ingest -> Cloud Run dbt
import os
from datetime import datetime, timedelta

from airflow.decorators import dag
from airflow.providers.google.cloud.operators.cloud_run import CloudRunExecuteJobOperator

from iceberg_metadata import create_iceberg_metadata_task

PROJECT_ID = (
    os.environ.get("GCP_PROJECT_ID")
    or os.environ.get("GOOGLE_CLOUD_PROJECT")
    or "{{ var.value.gcp_project_id }}"
)
REGION = os.environ.get("CLOUD_RUN_REGION", "europe-west3")
INGESTION_JOB_NAME = os.environ.get("CLOUD_RUN_INGESTION_JOB", "urban-surge-ingest")
DBT_JOB_NAME = os.environ.get("CLOUD_RUN_DBT_JOB", "urban-surge-dbt")
OPENMETADATA_JOB_NAME = os.environ.get(
    "CLOUD_RUN_OPENMETADATA_JOB", "urban-surge-openmetadata"
)
GCP_CONN_ID = os.environ.get("AIRFLOW_GCP_CONN_ID", "google_cloud_default")
GCS_BUCKET = os.environ.get("GCS_BUCKET") or "{{ var.value.gcs_bucket }}"
GOVERNANCE_BUCKET = (
    os.environ.get("GOVERNANCE_BUCKET") or "{{ var.value.governance_bucket }}"
)

default_args = {
    "owner": "data-engineering",
    "retries": 2,
    "retry_delay": timedelta(minutes=5),

}

@dag(
    dag_id="urban_surge_autobahn_daily",
    description="Daily ingestion of Autobahn roadworks, closures & warnings into GCS Iceberg",
    schedule="0 6 * * *",  # Runs daily at 06:00 UTC (morning dispatch window)
    start_date=datetime(2026, 1, 1),
    catchup=False,
    max_active_runs=1,
    default_args=default_args,
    tags=["cloud-run", "iceberg", "dbt", "daily"],
)
def urban_surge_autobahn_daily():
    ingest_daily = CloudRunExecuteJobOperator(
        task_id="cloud_run_ingest_daily",
        project_id=PROJECT_ID,
        region=REGION,
        job_name=INGESTION_JOB_NAME,
        gcp_conn_id=GCP_CONN_ID,
        overrides={
            "container_overrides": [
                {
                    "args": [
                        "--targets",
                        "autobahn",
                        "--run-id",
                        "{{ run_id }}",
                        "--watermark",
                        "{{ data_interval_start }}",
                    ]
                }
            ]
        },
    )

    refresh_metadata = create_iceberg_metadata_task(
        task_id="refresh_iceberg_metadata",
        project_id=PROJECT_ID,
        region=REGION,
        gcp_conn_id=GCP_CONN_ID,
        gcs_bucket=GCS_BUCKET,
        archive_bucket=GOVERNANCE_BUCKET,
    )

    run_dbt_daily = CloudRunExecuteJobOperator(
        task_id="cloud_run_dbt_daily",
        project_id=PROJECT_ID,
        region=REGION,
        job_name=DBT_JOB_NAME,
        gcp_conn_id=GCP_CONN_ID,
        overrides={
            "container_overrides": [
                {
                    "args": ["build", "--select", "tag:daily+"],
                    "env": [
                        {
                            "name": "DBT_ARTIFACTS_PREFIX",
                            "value": "openmetadata/dbt/{{ run_id }}/",
                        }
                    ],
                }
            ]
        },
    )

    sync_openmetadata = CloudRunExecuteJobOperator(
        task_id="cloud_run_sync_openmetadata",
        project_id=PROJECT_ID,
        region=REGION,
        job_name=OPENMETADATA_JOB_NAME,
        gcp_conn_id=GCP_CONN_ID,
        overrides={
            "container_overrides": [
                {
                    "env": [
                        {
                            "name": "DBT_ARTIFACTS_PREFIX",
                            "value": "openmetadata/dbt/{{ run_id }}/",
                        }
                    ]
                }
            ]
        },
    )

    ingest_daily >> refresh_metadata >> run_dbt_daily >> sync_openmetadata

urban_surge_autobahn_daily()
