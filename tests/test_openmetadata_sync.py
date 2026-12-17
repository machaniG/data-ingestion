from __future__ import annotations

from pathlib import Path

import pytest

from scripts.openmetadata_sync import (
    AIRFLOW_SERVICE_NAME,
    BIGQUERY_SERVICE_NAME,
    build_workflows,
)
from scripts.upload_dbt_artifacts import upload_dbt_artifacts


@pytest.fixture
def workflow_env():
    return {
        "OPENMETADATA_HOST": "https://catalog.example.com/api",
        "OPENMETADATA_JWT_TOKEN": "test-token",
        "GCP_PROJECT_ID": "urban-surge",
        "AIRFLOW_HOST": "https://composer.example.com",
        "DBT_ARTIFACTS_BUCKET": "urban-surge-governance",
        "DBT_ARTIFACTS_PREFIX": "openmetadata/dbt/run-123/",
    }


def test_build_workflows_configures_bigquery_airflow_and_dbt(workflow_env):
    workflows = dict(build_workflows(workflow_env))

    assert set(workflows) == {
        "BigQuery metadata",
        "Airflow metadata",
        "dbt models and lineage",
    }
    bigquery = workflows["BigQuery metadata"]["source"]
    airflow = workflows["Airflow metadata"]["source"]
    dbt = workflows["dbt models and lineage"]["source"]

    assert bigquery["serviceName"] == BIGQUERY_SERVICE_NAME
    assert (
        bigquery["serviceConnection"]["config"]["credentials"]["gcpConfig"]["type"]
        == "gcp_adc"
    )
    assert airflow["serviceName"] == AIRFLOW_SERVICE_NAME
    assert airflow["serviceConnection"]["config"]["connection"]["authConfig"] == {
        "credentials": {"gcpConfig": {}}
    }
    assert dbt["serviceName"] == BIGQUERY_SERVICE_NAME
    assert (
        dbt["sourceConfig"]["config"]["dbtConfigSource"]["dbtPrefixConfig"][
            "dbtObjectPrefix"
        ]
        == "openmetadata/dbt/run-123/"
    )
    assert all(
        config["workflowConfig"]["openMetadataServerConfig"]["storeServiceConnection"]
        is False
        for config in workflows.values()
    )


def test_dbt_sync_can_be_paused_without_disabling_other_connectors(workflow_env):
    workflow_env["OPENMETADATA_DBT_SYNC_ENABLED"] = "false"

    workflows = dict(build_workflows(workflow_env))

    assert set(workflows) == {"BigQuery metadata", "Airflow metadata"}


@pytest.mark.parametrize(
    ("name", "value"),
    [
        ("OPENMETADATA_HOST", "catalog.example.com/api"),
        ("OPENMETADATA_HOST", "https://user:password@catalog.example.com/api"),
        ("AIRFLOW_HOST", "ftp://composer.example.com"),
    ],
)
def test_invalid_service_urls_are_rejected(workflow_env, name, value):
    workflow_env[name] = value

    with pytest.raises(ValueError):
        build_workflows(workflow_env)


def test_upload_dbt_artifacts_to_run_scoped_prefix(tmp_path):
    target_dir = tmp_path / "target"
    target_dir.mkdir()
    (target_dir / "manifest.json").write_text('{"metadata": {}}', encoding="utf-8")

    class Blob:
        def __init__(self, object_name):
            self.object_name = object_name
            self.uploaded_file = None

        def upload_from_filename(self, filename):
            self.uploaded_file = Path(filename)

    class Bucket:
        def __init__(self):
            self.blobs = {}

        def blob(self, object_name):
            self.blobs[object_name] = Blob(object_name)
            return self.blobs[object_name]

    class StorageClient:
        def __init__(self):
            self.bucket_instance = Bucket()

        def bucket(self, bucket_name):
            assert bucket_name == "urban-surge-governance"
            return self.bucket_instance

    client = StorageClient()
    uploaded = upload_dbt_artifacts(
        target_dir,
        "urban-surge-governance",
        "openmetadata/dbt/run-123/",
        storage_client=client,
    )

    assert uploaded == ["openmetadata/dbt/run-123/manifest.json"]
    assert all(blob.uploaded_file is not None for blob in client.bucket_instance.blobs.values())


def test_upload_requires_manifest_and_valid_prefix(tmp_path):
    with pytest.raises(FileNotFoundError, match="manifest.json"):
        upload_dbt_artifacts(tmp_path, "governance", "dbt/run", storage_client=object())

    manifest = tmp_path / "manifest.json"
    manifest.write_text("{}", encoding="utf-8")
    with pytest.raises(ValueError, match="object prefix"):
        upload_dbt_artifacts(
            tmp_path,
            "governance",
            "../invalid",
            storage_client=object(),
        )
