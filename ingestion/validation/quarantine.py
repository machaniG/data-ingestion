# yields valid rows to the main table and diverts failing rows to a shared quarantine_records Iceberg table
# giving full observability into why records were rejected
import json
import hashlib
from datetime import datetime, timezone
from typing import Any, Callable, Iterable, Iterator, Optional, Type
from pydantic import BaseModel, ValidationError

from ingestion.governance import load_ingestion_policy
from ingestion.monitoring.telemetry import SourceRunTelemetry, pipeline_run_id
from ingestion.validation.pii_sanitizer import sanitize_payload


class StructuralValidationError(ValueError):
    pass


class QuarantineThresholdExceeded(ValueError):
    pass


def validate_or_quarantine(
    rows: Iterable[dict[str, Any]],
    contract: Type[BaseModel],
    source_name: str,
    quarantine_bucket: list[dict[str, Any]],
    telemetry_bucket: list[dict[str, Any]] | None = None,
    run_id: str | None = None,
    flush: Optional[Callable[[list[dict[str, Any]]], None]] = None,
    flush_size: int = 10_000,
) -> Iterator[dict[str, Any]]:
    """
    Validates each row against a Pydantic contract.
    Valid rows are yielded; invalid rows are appended to `quarantine_bucket`.

    If `flush` is given, it receives quarantined rows in batches of `flush_size`
    (plus any remainder at the end), and the bucket is emptied after each
    successful call.
    """
    policy = load_ingestion_policy()
    threshold = policy["validation"]["quarantine_threshold"]
    contract_version = policy["schema_evolution"]["contract_version"]
    idempotency = policy.get("idempotency", {})
    key_fields = idempotency.get("source_record_keys", {}).get(source_name)
    if idempotency.get("enabled") and idempotency.get("strategy") == "source_record_key":
        if not key_fields:
            raise ValueError(
                f"No source-record key configured for ingestion source {source_name!r}"
            )
    metrics = SourceRunTelemetry(
        source_name=source_name,
        contract_name=contract.__name__,
        run_id=run_id or pipeline_run_id(),
        contract_version=contract_version,
    )

    validate = contract.__pydantic_validator__.validate_python
    serialize = contract.__pydantic_serializer__.to_python
    quarantine = quarantine_bucket.append
    now, utc, dumps = datetime.now, timezone.utc, json.dumps

    try:
        for raw_row in rows:
            metrics.rows_read += 1
            row_valid = False
            try:
                clean = serialize(validate(raw_row), by_alias=True)
            except ValidationError as exc:
                missing_fields = [
                    error["loc"]
                    for error in exc.errors()
                    if error["type"] == "missing"
                ]
                if missing_fields:
                    error = StructuralValidationError(
                        f"{source_name} is missing required contract fields: "
                        f"{missing_fields}"
                    )
                    metrics.finish(status="FAILED_STRUCTURAL_VALIDATION", error=error)
                    raise error from exc

                quarantine(
                    {
                        "run_id": metrics.run_id,
                        "source_name": source_name,
                        "contract_version": contract_version,
                        "error_reason": exc.json(
                            include_url=False,
                            include_input=False,
                        ),
                        "raw_payload": dumps(
                            sanitize_payload(raw_row, source_name=source_name),
                            default=str,
                        ),
                        "_quarantined_at": now(utc).isoformat(),
                    }
                )
                metrics.rows_quarantined += 1
                if flush and len(quarantine_bucket) >= flush_size:
                    flush(quarantine_bucket[:flush_size])
                    del quarantine_bucket[:flush_size]
            else:
                metrics.rows_accepted += 1
                row_valid = True

            if (
                metrics.rows_read >= threshold["min_sample_size"]
                and metrics.rows_quarantined / metrics.rows_read
                > threshold["max_percentage"] / 100
            ):
                error = QuarantineThresholdExceeded(
                    f"{source_name} exceeded the quarantine threshold: "
                    f"{metrics.rows_quarantined}/{metrics.rows_read} rows "
                    f"({metrics.rows_quarantined / metrics.rows_read:.1%}) "
                    f"rejected; maximum is {threshold['max_percentage']:.1f}%."
                )
                metrics.finish(status="FAILED_QUARANTINE_THRESHOLD", error=error)
                raise error

            if row_valid:
                clean["_pipeline_run_id"] = metrics.run_id
                clean["_contract_version"] = contract_version
                if key_fields:
                    key_values = [
                        sorted(clean[field])
                        if isinstance(clean[field], list)
                        else clean[field]
                        for field in key_fields
                    ]
                    clean["_source_record_key"] = hashlib.sha256(
                        json.dumps(
                            [source_name, *key_values],
                            sort_keys=True,
                            separators=(",", ":"),
                            default=str,
                        ).encode("utf-8")
                    ).hexdigest()
                yield clean

        if flush and quarantine_bucket:
            flush(quarantine_bucket.copy())
            quarantine_bucket.clear()
    except Exception as exc:
        if metrics.ended_at is None:
            metrics.finish(status="FAILED", error=exc)
        raise
    finally:
        if metrics.ended_at is None:
            metrics.finish()
        if telemetry_bucket is not None:
            telemetry_bucket.append(metrics.to_record())