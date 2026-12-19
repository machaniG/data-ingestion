import argparse
import gzip
import hashlib
import json
import logging
import os
import uuid
from datetime import datetime, timezone
from typing import Any
from urllib.parse import quote

logger = logging.getLogger(__name__)

ICEBERG_DATASET_PREFIX = "raw_context"
BIGQUERY_DATASET = "raw_external"
BIGQUERY_CONNECTION_ID = "urban-surge-gcs"
ARCHIVE_PREFIX = "iceberg_metadata"
ICEBERG_TABLES = (
    "live_traffic_flow",
    "hourly_weather",
    "autobahn_events",
    "public_holidays",
    "airbnb_listings",
    "airbnb_calendar",
)


class _StorageAdapter:
    def __init__(self, client: Any) -> None:
        self.client = client

    def list(self, bucket_name: str, prefix: str) -> list[str]:
        return [
            blob.name
            for blob in self.client.list_blobs(bucket_name, prefix=prefix)
        ]

    def download(self, bucket_name: str, object_name: str) -> bytes:
        return self.client.bucket(bucket_name).blob(object_name).download_as_bytes()

    def upload(
        self,
        bucket_name: str,
        object_name: str,
        data: bytes,
        mime_type: str,
    ) -> None:
        self.client.bucket(bucket_name).blob(object_name).upload_from_string(
            data,
            content_type=mime_type,
        )


class _BigQueryAdapter:
    def __init__(self, client: Any, credentials: Any) -> None:
        self.client = client
        self.credentials = credentials

    def get_client(self, project_id: str, location: str) -> Any:
        return self.client

    def get_credentials(self) -> Any:
        return self.credentials


def latest_metadata_object(object_names: list[str], metadata_prefix: str) -> str:
    candidates = sorted(
        name
        for name in object_names
        if name.startswith(metadata_prefix) and name.endswith(".json")
    )
    if not candidates:
        raise FileNotFoundError(
            f"No Iceberg metadata JSON files found under {metadata_prefix}"
        )
    return candidates[-1]


def refresh_iceberg_metadata(
    project_id: str,
    gcs_bucket: str,
    archive_bucket: str,
    location: str,
    run_id: str,
    try_number: str | int,
    bigquery_connection_id: str = BIGQUERY_CONNECTION_ID,
    gcs_hook: Any | None = None,
    bigquery_hook: Any | None = None,
    bigquery_service: Any | None = None,
) -> dict[str, str]:
    if not run_id:
        raise ValueError("A workflow run_id is required to archive Iceberg metadata")
    if not gcs_bucket or not archive_bucket or gcs_bucket == archive_bucket:
        raise ValueError(
            "The governance archive bucket must be configured and separate from "
            "the ingestion data bucket"
        )

    if gcs_hook is None or bigquery_hook is None or bigquery_service is None:
        import google.auth
        from google.cloud import bigquery, storage
        from googleapiclient.discovery import build

        credentials, _ = google.auth.default(
            scopes=["https://www.googleapis.com/auth/cloud-platform"]
        )
        if gcs_hook is None:
            gcs_hook = _StorageAdapter(
                storage.Client(project=project_id, credentials=credentials)
            )
        if bigquery_hook is None:
            bigquery_hook = _BigQueryAdapter(
                bigquery.Client(
                    project=project_id,
                    location=location,
                    credentials=credentials,
                ),
                credentials,
            )
        if bigquery_service is None:
            bigquery_service = build(
                "bigquery",
                "v2",
                credentials=credentials,
                cache_discovery=False,
            )

    bigquery_client = bigquery_hook.get_client(
        project_id=project_id,
        location=location,
    )
    existing_table_ids = {
        table.table_id
        for table in bigquery_client.list_tables(f"{project_id}.{BIGQUERY_DATASET}")
    }
    attempt_id = uuid.uuid4().hex
    archive_records = []

    for table_name in ICEBERG_TABLES:
        metadata_prefix = f"{ICEBERG_DATASET_PREFIX}/{table_name}/metadata/"
        object_names = gcs_hook.list(bucket_name=gcs_bucket, prefix=metadata_prefix)
        try:
            metadata_object = latest_metadata_object(object_names, metadata_prefix)
        except FileNotFoundError:
            logger.info("Skipping %s; no Iceberg metadata exists yet", table_name)
            continue

        metadata_content = gcs_hook.download(
            bucket_name=gcs_bucket,
            object_name=metadata_object,
        )
        if not isinstance(metadata_content, bytes):
            raise TypeError(
                f"Expected bytes for gs://{gcs_bucket}/{metadata_object}, "
                f"got {type(metadata_content).__name__}"
            )

        try:
            metadata_document = json.loads(metadata_content)
        except json.JSONDecodeError as error:
            raise ValueError(
                f"Invalid Iceberg metadata JSON: gs://{gcs_bucket}/{metadata_object}"
            ) from error
        if not isinstance(metadata_document, dict) or "format-version" not in metadata_document:
            raise ValueError(
                f"Object is not an Iceberg metadata document: "
                f"gs://{gcs_bucket}/{metadata_object}"
            )

        source_uri = f"gs://{gcs_bucket}/{metadata_object}"
        content_sha256 = hashlib.sha256(metadata_content).hexdigest()
        archived_object = (
            f"{ARCHIVE_PREFIX}/run_id={quote(run_id, safe='')}/"
            f"attempt={try_number}-{attempt_id}/"
            f"table={table_name}/{content_sha256}.metadata.json.gz"
        )
        gcs_hook.upload(
            bucket_name=archive_bucket,
            object_name=archived_object,
            data=gzip.compress(metadata_content, mtime=0),
            mime_type="application/gzip",
        )

        table_id = f"{project_id}.{BIGQUERY_DATASET}.{table_name}"
        if table_name not in existing_table_ids:
            connection = f"{project_id}.{location}.{bigquery_connection_id}"
            query = f"""
                CREATE OR REPLACE EXTERNAL TABLE `{table_id}`
                WITH CONNECTION `{connection}`
                OPTIONS (
                    format = 'ICEBERG',
                    uris = [{json.dumps(source_uri)}]
                )
            """
            bigquery_client.query(query).result()
            existing_table_ids.add(table_name)
            logger.info("Created BigQuery Iceberg table %s from %s", table_id, source_uri)
        else:
            table = bigquery_client.get_table(table_id)
            external_config = table.external_data_configuration
            source_format = (
                external_config.source_format.upper()
                if external_config and external_config.source_format
                else ""
            )
            if source_format != "ICEBERG":
                raise ValueError(
                    f"BigQuery table {table_id} is not an Iceberg external table"
                )

            if list(external_config.source_uris or []) != [source_uri]:
                bigquery_service.tables().patch(
                    projectId=project_id,
                    datasetId=BIGQUERY_DATASET,
                    tableId=table_name,
                    body={
                        "externalDataConfiguration": {
                            "sourceFormat": "ICEBERG",
                            "sourceUris": [source_uri],
                        },
                        "schema": None,
                    },
                    autodetect_schema=True,
                ).execute()
                logger.info("Updated BigQuery metadata for %s to %s", table_id, source_uri)
            else:
                logger.info("BigQuery metadata is already current for %s", table_id)

        archive_records.append(
            {
                "table": table_name,
                "metadata_uri": source_uri,
                "archive_uri": f"gs://{archive_bucket}/{archived_object}",
                "sha256": content_sha256,
                "iceberg_snapshot_id": str(
                    metadata_document.get("current-snapshot-id", "")
                ),
            }
        )

    if not archive_records:
        raise FileNotFoundError(
            f"No Iceberg metadata found under gs://{gcs_bucket}/{ICEBERG_DATASET_PREFIX}/"
        )

    manifest = {
        "run_id": run_id,
        "attempt": int(try_number),
        "created_at": datetime.now(timezone.utc).isoformat(),
        "project_id": project_id,
        "gcs_bucket": gcs_bucket,
        "bigquery_dataset": BIGQUERY_DATASET,
        "records": archive_records,
    }
    manifest_object = (
        f"{ARCHIVE_PREFIX}/run_id={quote(run_id, safe='')}/"
        f"attempt={try_number}-{attempt_id}/manifest.json.gz"
    )
    gcs_hook.upload(
        bucket_name=archive_bucket,
        object_name=manifest_object,
        data=gzip.compress(json.dumps(manifest, sort_keys=True).encode("utf-8"), mtime=0),
        mime_type="application/gzip",
    )

    manifest_uri = f"gs://{archive_bucket}/{manifest_object}"
    logger.info("Archived Iceberg metadata governance manifest to %s", manifest_uri)
    return {"manifest_uri": manifest_uri}


def _required_environment_variable(name: str) -> str:
    value = os.environ.get(name, "").strip()
    if not value:
        raise ValueError(f"Required environment variable {name} is not set")
    return value


def main(argv: list[str] | None = None) -> None:
    parser = argparse.ArgumentParser(
        description="Refresh BigQuery Iceberg metadata pointers and archive metadata."
    )
    parser.add_argument("--run-id", required=True)
    parser.add_argument("--try-number", type=int, default=1)
    args = parser.parse_args(argv)

    project_id = os.environ.get("GCP_PROJECT_ID") or os.environ.get(
        "GOOGLE_CLOUD_PROJECT", ""
    )
    if not project_id:
        raise ValueError("GCP_PROJECT_ID or GOOGLE_CLOUD_PROJECT is required")

    refresh_iceberg_metadata(
        project_id=project_id,
        gcs_bucket=_required_environment_variable("GCS_BUCKET"),
        archive_bucket=_required_environment_variable("GOVERNANCE_BUCKET"),
        location=_required_environment_variable("CLOUD_RUN_REGION"),
        run_id=args.run_id,
        try_number=args.try_number,
        bigquery_connection_id=_required_environment_variable(
            "BIGQUERY_CONNECTION_ID"
        ),
    )


if __name__ == "__main__":
    logging.basicConfig(level=os.environ.get("LOG_LEVEL", "INFO"))
    main()
