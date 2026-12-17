from __future__ import annotations

import argparse
import logging
import os
from collections.abc import Mapping
from typing import Any
from urllib.parse import urlsplit

logger = logging.getLogger("openmetadata_sync")

BIGQUERY_SERVICE_NAME = "urban_surge_bigquery"
AIRFLOW_SERVICE_NAME = "urban_surge_airflow"
DBT_SCHEMA_PATTERN = (
    r"^(raw_external|analytics_marts|analytics_marts_staging|"
    r"analytics_marts_analytics_marts|analytics_marts_elementary)$"
)


def _required(env: Mapping[str, str], name: str) -> str:
    value = env.get(name, "").strip()
    if not value:
        raise ValueError(f"Required environment variable {name} is not set")
    return value


def _validate_url(value: str, name: str, *, api_root: bool = False) -> str:
    parsed = urlsplit(value)
    if (
        parsed.scheme not in {"http", "https"}
        or not parsed.netloc
        or parsed.username
        or parsed.password
        or parsed.query
        or parsed.fragment
    ):
        raise ValueError(f"{name} must be an absolute HTTP(S) URL without credentials or query")
    if api_root and parsed.path.rstrip("/") != "/api":
        raise ValueError(f"{name} must include the OpenMetadata /api path")
    return value.rstrip("/")


def _dbt_sync_enabled(env: Mapping[str, str]) -> bool:
    value = env.get("OPENMETADATA_DBT_SYNC_ENABLED", "true").strip().lower()
    if value not in {"true", "false"}:
        raise ValueError("OPENMETADATA_DBT_SYNC_ENABLED must be 'true' or 'false'")
    return value == "true"


def _dbt_prefix(env: Mapping[str, str]) -> str:
    prefix = _required(env, "DBT_ARTIFACTS_PREFIX").strip("/")
    if not prefix or any(part in {".", ".."} for part in prefix.split("/")):
        raise ValueError("DBT_ARTIFACTS_PREFIX must be a non-empty GCS object prefix")
    return f"{prefix}/"


def _workflow_config(
    source: dict[str, Any],
    server_url: str,
    jwt_token: str,
) -> dict[str, Any]:
    return {
        "source": source,
        "sink": {"type": "metadata-rest", "config": {}},
        "workflowConfig": {
            "loggerLevel": "INFO",
            "openMetadataServerConfig": {
                "hostPort": server_url,
                "authProvider": "openmetadata",
                "securityConfig": {"jwtToken": jwt_token},
                "storeServiceConnection": False,
            },
        },
    }


def build_workflows(env: Mapping[str, str]) -> list[tuple[str, dict[str, Any]]]:
    server_url = _validate_url(
        _required(env, "OPENMETADATA_HOST"),
        "OPENMETADATA_HOST",
        api_root=True,
    )
    jwt_token = _required(env, "OPENMETADATA_JWT_TOKEN")
    project_id = _required(env, "GCP_PROJECT_ID")
    airflow_host = _validate_url(_required(env, "AIRFLOW_HOST"), "AIRFLOW_HOST")

    adc = {"type": "gcp_adc"}
    bigquery_source = {
        "type": "bigquery",
        "serviceName": BIGQUERY_SERVICE_NAME,
        "serviceConnection": {
            "config": {
                "type": "BigQuery",
                "credentials": {"gcpConfig": adc},
                "billingProjectId": project_id,
            }
        },
        "sourceConfig": {
            "config": {
                "type": "DatabaseMetadata",
                "schemaFilterPattern": {
                    "includes": [DBT_SCHEMA_PATTERN],
                },
            }
        },
    }
    airflow_source = {
        "type": "Airflow",
        "serviceName": AIRFLOW_SERVICE_NAME,
        "serviceConnection": {
            "config": {
                "type": "Airflow",
                "hostPort": airflow_host,
                "numberOfStatus": 10,
                "connection": {
                    "type": "RestAPI",
                    "authConfig": {"credentials": {"gcpConfig": {}}},
                    "apiVersion": "auto",
                    "verifySSL": True,
                },
            }
        },
        "sourceConfig": {"config": {"type": "PipelineMetadata"}},
    }

    workflows = [
        (
            "BigQuery metadata",
            _workflow_config(bigquery_source, server_url, jwt_token),
        ),
        (
            "Airflow metadata",
            _workflow_config(airflow_source, server_url, jwt_token),
        ),
    ]

    if _dbt_sync_enabled(env):
        dbt_source = {
            "type": "dbt",
            "serviceName": BIGQUERY_SERVICE_NAME,
            "sourceConfig": {
                "config": {
                    "type": "DBT",
                    "dbtConfigSource": {
                        "dbtConfigType": "gcs",
                        "dbtSecurityConfig": {"gcpConfig": adc},
                        "dbtPrefixConfig": {
                            "dbtBucketName": _required(env, "DBT_ARTIFACTS_BUCKET"),
                            "dbtObjectPrefix": _dbt_prefix(env),
                        },
                    },
                    "dbtUpdateDescriptions": True,
                    "dbtUpdateOwners": False,
                    "includeTags": True,
                    "schemaFilterPattern": {
                        "includes": [DBT_SCHEMA_PATTERN],
                    },
                }
            },
        }
        workflows.append(
            ("dbt models and lineage", _workflow_config(dbt_source, server_url, jwt_token))
        )
    else:
        logger.warning("dbt metadata sync is disabled by OPENMETADATA_DBT_SYNC_ENABLED")

    return workflows


def run_workflows(workflows: list[tuple[str, dict[str, Any]]]) -> None:
    from metadata.workflow.metadata import MetadataWorkflow

    for name, config in workflows:
        logger.info("Starting OpenMetadata %s workflow", name)
        workflow = MetadataWorkflow.create(config)
        try:
            workflow.execute()
            workflow.raise_from_status()
            workflow.print_status()
        finally:
            workflow.stop()
        logger.info("Completed OpenMetadata %s workflow", name)


def validate_workflows(workflows: list[tuple[str, dict[str, Any]]]) -> None:
    from metadata.ingestion.api.parser import parse_workflow_config_gracefully

    for name, config in workflows:
        logger.info("Validating OpenMetadata %s workflow configuration", name)
        parse_workflow_config_gracefully(config)


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument(
        "--validate-only",
        action="store_true",
        help="Validate connector configuration without connecting to external services",
    )
    args = parser.parse_args()
    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s %(levelname)s %(name)s: %(message)s",
    )
    workflows = build_workflows(os.environ)
    if args.validate_only:
        validate_workflows(workflows)
    else:
        run_workflows(workflows)


if __name__ == "__main__":
    main()
