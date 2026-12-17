from functools import lru_cache
from pathlib import Path
from typing import Any

import yaml


POLICY_PATH = (
    Path(__file__).resolve().parents[1]
    / "governance"
    / "policies"
    / "quality_and_sla_standards.yml"
)


@lru_cache(maxsize=1)
def load_ingestion_policy() -> dict[str, Any]:
    with POLICY_PATH.open(encoding="utf-8") as policy_file:
        policy = yaml.safe_load(policy_file)
    if not isinstance(policy, dict):
        raise ValueError(f"Ingestion policy must be a YAML mapping: {POLICY_PATH}")

    version = policy.get("schema_evolution", {}).get("contract_version")
    if not isinstance(version, str) or not version.strip():
        raise ValueError("Ingestion policy must define schema_evolution.contract_version")

    threshold = policy.get("validation", {}).get("quarantine_threshold", {})
    percentage = threshold.get("max_percentage")
    sample_size = threshold.get("min_sample_size")
    if not isinstance(percentage, (int, float)) or not 0 <= percentage <= 100:
        raise ValueError("quarantine_threshold.max_percentage must be between 0 and 100")
    if not isinstance(sample_size, int) or sample_size < 1:
        raise ValueError("quarantine_threshold.min_sample_size must be a positive integer")

    retries = policy.get("retries", {}).get("max_attempts")
    if not isinstance(retries, int) or retries < 1:
        raise ValueError("retries.max_attempts must be a positive integer")
    idempotency = policy.get("idempotency", {})
    if idempotency.get("enabled") and idempotency.get("strategy") == "source_record_key":
        source_keys = idempotency.get("source_record_keys")
        if not isinstance(source_keys, dict) or not source_keys:
            raise ValueError(
                "idempotency.source_record_keys must map every ingestion source to key fields"
            )
        if any(
            not isinstance(fields, list)
            or not fields
            or any(not isinstance(field, str) or not field for field in fields)
            for fields in source_keys.values()
        ):
            raise ValueError("Each idempotency source key must be a non-empty list of fields")
    return policy
