import gzip
import json

import pytest

from ingestion.monitoring import iceberg_metadata


class FakeGCSHook:
    def __init__(self):
        self.uploads = {}

    def list(self, bucket_name, prefix):
        return [
            f"{prefix}00001.metadata.json",
            f"{prefix}00002.metadata.json",
            f"{prefix}unrelated.json.gz",
        ]

    def download(self, bucket_name, object_name):
        return json.dumps(
            {"format-version": 2, "current-snapshot-id": 123}
        ).encode()

    def upload(self, bucket_name, object_name, data, mime_type):
        self.uploads[(bucket_name, object_name)] = (data, mime_type)


class FakeExternalConfig:
    def __init__(self, source_uris=None, source_format="ICEBERG"):
        self.source_uris = source_uris or []
        self.source_format = source_format


class FakeTable:
    def __init__(self, source_format="ICEBERG"):
        self.external_data_configuration = FakeExternalConfig(
            source_uris=["gs://data-bucket/old.metadata.json"],
            source_format=source_format,
        )


class FakeBigQueryClient:
    def __init__(self, source_format="ICEBERG", missing_tables=None):
        self.tables = {}
        self.source_format = source_format
        missing_table_names = {
            table_id.rsplit(".", 1)[-1] for table_id in (missing_tables or set())
        }
        self.table_ids = set(iceberg_metadata.ICEBERG_TABLES) - missing_table_names
        self.queries = []

    def list_tables(self, dataset_id):
        return [FakeTableListItem(table_id) for table_id in sorted(self.table_ids)]

    def get_table(self, table_id):
        return self.tables.setdefault(
            table_id, FakeTable(source_format=self.source_format)
        )

    def query(self, query):
        self.queries.append(query)
        return FakeQueryJob()


class FakeTableListItem:
    def __init__(self, table_id):
        self.table_id = table_id


class FakeQueryJob:
    def result(self):
        return None


class FakeBigQueryService:
    def __init__(self, client):
        self.client = client
        self.patch_requests = []
        self.pending_request = None

    def tables(self):
        return self

    def patch(self, **kwargs):
        self.patch_requests.append(kwargs)
        self.pending_request = kwargs
        return self

    def execute(self):
        request = self.pending_request
        table_id = (
            f"{request['projectId']}.{request['datasetId']}.{request['tableId']}"
        )
        table = self.client.tables[table_id]
        table.external_data_configuration.source_uris = request["body"][
            "externalDataConfiguration"
        ]["sourceUris"]
        return {}


class FakeBigQueryHook:
    def __init__(self, client, credentials):
        self.client = client
        self.credentials = credentials

    def get_client(self, project_id, location):
        return self.client

    def get_credentials(self):
        return self.credentials


class FakePartialGCSHook(FakeGCSHook):
    def list(self, bucket_name, prefix):
        if prefix == "raw_context/autobahn_events/metadata/":
            return []
        return super().list(bucket_name, prefix)


def test_latest_metadata_object_uses_latest_json_and_ignores_archives():
    prefix = "raw_context/hourly_weather/metadata/"

    result = iceberg_metadata.latest_metadata_object(
        [
            f"{prefix}00002.metadata.json",
            f"{prefix}00001.metadata.json",
            f"{prefix}00099.metadata.json.gz",
        ],
        prefix,
    )

    assert result == f"{prefix}00002.metadata.json"


def test_refresh_archives_metadata_and_updates_each_bigquery_table():
    gcs_hook = FakeGCSHook()
    bq_client = FakeBigQueryClient()
    bq_service = FakeBigQueryService(bq_client)

    result = iceberg_metadata.refresh_iceberg_metadata(
        project_id="project",
        gcs_bucket="data-bucket",
        archive_bucket="governance-bucket",
        location="europe-west3",
        run_id="scheduled__2026-12-16T09:00:00+00:00",
        try_number="1",
        gcs_hook=gcs_hook,
        bigquery_hook=FakeBigQueryHook(bq_client, credentials=object()),
        bigquery_service=bq_service,
    )

    assert len(bq_service.patch_requests) == len(iceberg_metadata.ICEBERG_TABLES)
    assert len(gcs_hook.uploads) == len(iceberg_metadata.ICEBERG_TABLES) + 1
    for table_name in iceberg_metadata.ICEBERG_TABLES:
        table_id = f"project.raw_external.{table_name}"
        assert (
            bq_client.tables[table_id].external_data_configuration.source_uris
            == [f"gs://data-bucket/raw_context/{table_name}/metadata/00002.metadata.json"]
        )
    assert all(
            request["autodetect_schema"] is True
        for request in bq_service.patch_requests
    )
    assert all(
            request["body"]["schema"] is None
            and request["body"]["externalDataConfiguration"]["sourceUris"]
            == [
                f"gs://data-bucket/raw_context/{request['tableId']}/metadata/00002.metadata.json"
            ]
            for request in bq_service.patch_requests
    )

    metadata_key = next(
            key for key in gcs_hook.uploads if key[1].endswith(".metadata.json.gz")
    )
    metadata_bytes, _ = gcs_hook.uploads[metadata_key]
    assert json.loads(gzip.decompress(metadata_bytes))["format-version"] == 2
    manifest_key = next(
        key for key in gcs_hook.uploads if key[1].endswith("/manifest.json.gz")
    )
    manifest_bytes, mime_type = gcs_hook.uploads[manifest_key]
    manifest = json.loads(gzip.decompress(manifest_bytes))
    assert mime_type == "application/gzip"
    assert len(manifest["records"]) == len(iceberg_metadata.ICEBERG_TABLES)
    assert result["manifest_uri"].startswith(
        "gs://governance-bucket/iceberg_metadata/"
    )


def test_refresh_rejects_non_iceberg_bigquery_table():
    gcs_hook = FakeGCSHook()
    bq_client = FakeBigQueryClient(source_format="PARQUET")
    bq_service = FakeBigQueryService(bq_client)

    with pytest.raises(ValueError, match="not an Iceberg external table"):
        iceberg_metadata.refresh_iceberg_metadata(
            project_id="project",
            gcs_bucket="data-bucket",
            archive_bucket="governance-bucket",
            location="europe-west3",
            run_id="manual__2026-12-16T09:00:00+00:00",
            try_number="1",
            gcs_hook=gcs_hook,
            bigquery_hook=FakeBigQueryHook(bq_client, credentials=object()),
            bigquery_service=bq_service,
        )


def test_refresh_creates_missing_tables_and_skips_tables_without_metadata():
    missing_table = "project.raw_external.live_traffic_flow"
    gcs_hook = FakePartialGCSHook()
    bq_client = FakeBigQueryClient(missing_tables={missing_table})
    bq_service = FakeBigQueryService(bq_client)

    iceberg_metadata.refresh_iceberg_metadata(
        project_id="project",
        gcs_bucket="data-bucket",
        archive_bucket="governance-bucket",
        location="europe-west3",
        run_id="hourly-run",
        try_number=1,
        gcs_hook=gcs_hook,
        bigquery_hook=FakeBigQueryHook(bq_client, credentials=object()),
        bigquery_service=bq_service,
    )

    assert len(bq_client.queries) == 1
    assert "CREATE OR REPLACE EXTERNAL TABLE `project.raw_external.live_traffic_flow`" in (
        bq_client.queries[0]
    )
    assert "WITH CONNECTION `project.europe-west3.urban-surge-gcs`" in (
        bq_client.queries[0]
    )
    assert "gs://data-bucket/raw_context/live_traffic_flow/metadata/00002.metadata.json" in (
        bq_client.queries[0]
    )
    assert len(bq_service.patch_requests) == len(iceberg_metadata.ICEBERG_TABLES) - 2
    assert len(gcs_hook.uploads) == len(iceberg_metadata.ICEBERG_TABLES)


def test_missing_metadata_fails_explicitly():
    with pytest.raises(FileNotFoundError, match="No Iceberg metadata JSON files"):
        iceberg_metadata.latest_metadata_object(
            [],
            "raw_context/hourly_weather/metadata/",
        )
