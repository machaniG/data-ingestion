# BigQuery Iceberg metadata pointer refresher
"""
This helper finds the newest *.metadata.json file in GCS for each updated Iceberg table and executes CREATE OR REPLACE EXTERNAL TABLE in BigQuery 
(which is a free metadata-only operation in BigQuery)
"""
import logging
from google.cloud import bigquery, storage

logger = logging.getLogger(__name__)

def refresh_bq_iceberg_tables(
    bucket_name: str,
    dataset_prefix: str,
    table_names: list[str],
    bq_project: str,
    bq_dataset: str = "raw_external",
    bq_connection: str = "europe-west3.gcs_lakehouse_conn",
) -> None:
    """
    Finds the latest Iceberg *.metadata.json file in GCS for each table
    and updates the corresponding BigQuery External Table pointer.
    """
    gcs_client = storage.Client(project=bq_project)
    bq_client = bigquery.Client(project=bq_project)

    for table in table_names:
        prefix = f"{dataset_prefix}/{table}/metadata/"
        blobs = [
            b for b in gcs_client.list_blobs(bucket_name, prefix=prefix)
            if b.name.endswith(".metadata.json")
        ]
        if not blobs:
            logger.warning("No Iceberg metadata.json found for %s under gs://%s/%s", table, bucket_name, prefix)
            continue

        # Sort by updated timestamp (or version filename) to get the latest snapshot
        latest_blob = max(blobs, key=lambda b: b.updated)
        latest_uri = f"gs://{bucket_name}/{latest_blob.name}"

        ddl = f"""
        CREATE OR REPLACE EXTERNAL TABLE `{bq_project}.{bq_dataset}.{table}`
        WITH CONNECTION `{bq_connection}`
        OPTIONS (
            format = 'ICEBERG',
            uris = ['{latest_uri}']
        );
        """
        bq_client.query(ddl).result()
        logger.info("Refreshed BigQuery Iceberg external table %s.%s -> %s", bq_dataset, table, latest_uri)
