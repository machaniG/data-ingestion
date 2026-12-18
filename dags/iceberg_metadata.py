import os

from airflow.providers.google.cloud.operators.cloud_run import CloudRunExecuteJobOperator


def openmetadata_sync_enabled() -> bool:
    value = os.environ.get("OPENMETADATA_SYNC_ENABLED", "false").strip().lower()
    if value not in {"true", "false"}:
        raise ValueError("OPENMETADATA_SYNC_ENABLED must be 'true' or 'false'")
    return value == "true"


def create_iceberg_metadata_task(
    task_id: str,
    project_id: str,
    region: str,
    gcp_conn_id: str,
    job_name: str,
) -> CloudRunExecuteJobOperator:
    return CloudRunExecuteJobOperator(
        task_id=task_id,
        project_id=project_id,
        region=region,
        job_name=job_name,
        gcp_conn_id=gcp_conn_id,
        overrides={
            "container_overrides": [
                {
                    "args": [
                        "--run-id",
                        "{{ run_id }}",
                        "--try-number",
                        "{{ ti.try_number }}",
                    ]
                }
            ]
        },
    )
