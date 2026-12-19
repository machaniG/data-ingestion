# Verifies DAG loads with zero import/cycle errors in CI
import sys
from pathlib import Path

import pytest
from airflow.models import DagBag

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "dags"))


@pytest.fixture(scope="module")
def dag_bag():
    return DagBag(dag_folder="dags/", include_examples=False)


def test_no_dag_import_errors(dag_bag):
    assert len(dag_bag.import_errors) == 0, f"DAG import errors found: {dag_bag.import_errors}"


def test_expected_dags_present(dag_bag):
    expected_dag_ids = {
        "urban_surge_hourly",
        "urban_surge_autobahn_daily",
        "urban_surge_manual_context",
    }
    assert expected_dag_ids.issubset(set(dag_bag.dags.keys()))


def test_all_dags_have_retries_and_no_catchup(dag_bag):
    for dag_id, dag in dag_bag.dags.items():
        assert dag.catchup is False, f"{dag_id} must set catchup=False"
        for task in dag.tasks:
            assert task.retries >= 1, f"Task {task.task_id} in {dag_id} must configure retries"


def test_ingestion_jobs_use_expected_targets(dag_bag):
    expected_args = {
        "urban_surge_hourly": [
            "--targets",
            "traffic",
            "weather",
            "--past-days",
            "1",
            "--run-id",
            "{{ run_id }}",
            "--watermark",
            "{{ data_interval_start }}",
        ],
        "urban_surge_autobahn_daily": [
            "--targets",
            "autobahn",
            "--run-id",
            "{{ run_id }}",
            "--watermark",
            "{{ data_interval_start }}",
        ],
        "urban_surge_manual_context": [
            "--targets",
            "holidays",
            "airbnb_listings",
            "airbnb_calendar",
            "--run-id",
            "{{ run_id }}",
            "--watermark",
            "{{ data_interval_start }}",
        ],
    }

    for dag_id, args in expected_args.items():
        dag = dag_bag.dags[dag_id]
        ingestion_task = next(
            task for task in dag.tasks if task.task_id.startswith("cloud_run_ingest")
        )
        assert ingestion_task.job_name
        assert ingestion_task.overrides["container_overrides"][0]["args"] == args


def test_dbt_jobs_run_after_ingestion(dag_bag):
    expected_dbt_args = {
        "urban_surge_hourly": ["build", "--select", "+tag:hourly+"],
        "urban_surge_autobahn_daily": ["build", "--select", "+tag:daily+"],
        "urban_surge_manual_context": ["build", "--select", "+tag:static"],
    }

    for dag in dag_bag.dags.values():
        ingestion_task = next(
            task for task in dag.tasks if task.task_id.startswith("cloud_run_ingest")
        )
        metadata_task = dag.get_task("refresh_iceberg_metadata")
        dbt_task = next(task for task in dag.tasks if task.task_id.startswith("cloud_run_dbt"))
        assert dbt_task.overrides["container_overrides"][0]["args"] == expected_dbt_args[
            dag.dag_id
        ]
        openmetadata_gate = dag.get_task("openmetadata_sync_enabled")
        openmetadata_task = dag.get_task("cloud_run_sync_openmetadata")
        assert metadata_task.task_id in ingestion_task.downstream_task_ids
        assert dbt_task.task_id in metadata_task.downstream_task_ids
        assert metadata_task.job_name == "urban-surge-metadata-refresh"
        assert metadata_task.overrides["container_overrides"][0]["args"] == [
            "--run-id",
            "{{ run_id }}",
            "--try-number",
            "{{ ti.try_number }}",
        ]
        assert openmetadata_gate.task_id in dbt_task.downstream_task_ids
        assert openmetadata_task.task_id in openmetadata_gate.downstream_task_ids
        assert openmetadata_task.job_name == "urban-surge-openmetadata"
        assert dbt_task.overrides["container_overrides"][0]["env"] == [
            {
                "name": "DBT_ARTIFACTS_PREFIX",
                "value": "openmetadata/dbt/{{ run_id }}/",
            }
        ]


def test_openmetadata_sync_gate_requires_explicit_true(monkeypatch):
    from iceberg_metadata import openmetadata_sync_enabled

    monkeypatch.delenv("OPENMETADATA_SYNC_ENABLED", raising=False)
    assert openmetadata_sync_enabled() is False

    monkeypatch.setenv("OPENMETADATA_SYNC_ENABLED", "true")
    assert openmetadata_sync_enabled() is True

    monkeypatch.setenv("OPENMETADATA_SYNC_ENABLED", "sometimes")
    with pytest.raises(ValueError, match="OPENMETADATA_SYNC_ENABLED"):
        openmetadata_sync_enabled()
