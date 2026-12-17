from __future__ import annotations

import logging
import os
from pathlib import Path

logger = logging.getLogger(__name__)


def upload_dbt_artifacts(
    target_dir: Path,
    bucket_name: str,
    object_prefix: str,
    storage_client: object | None = None,
) -> list[str]:
    prefix = object_prefix.strip("/")
    if not bucket_name:
        raise ValueError("DBT_ARTIFACTS_BUCKET is required to publish dbt artifacts")
    if not prefix or any(part in {".", ".."} for part in prefix.split("/")):
        raise ValueError("DBT_ARTIFACTS_PREFIX must be a non-empty GCS object prefix")

    manifest_path = target_dir / "manifest.json"
    if not manifest_path.is_file():
        raise FileNotFoundError(f"Required dbt artifact not found: {manifest_path}")

    if storage_client is None:
        from google.cloud import storage

        storage_client = storage.Client()

    bucket = storage_client.bucket(bucket_name)
    object_name = f"{prefix}/manifest.json"
    bucket.blob(object_name).upload_from_filename(str(manifest_path))
    logger.info("Uploaded dbt manifest to gs://%s/%s", bucket_name, object_name)
    return [object_name]


def main() -> None:
    bucket_name = os.environ.get("DBT_ARTIFACTS_BUCKET", "").strip()
    object_prefix = os.environ.get("DBT_ARTIFACTS_PREFIX", "").strip()
    upload_dbt_artifacts(
        target_dir=Path(os.environ.get("DBT_TARGET_PATH", "/app/dbt/target")),
        bucket_name=bucket_name,
        object_prefix=object_prefix,
    )


if __name__ == "__main__":
    logging.basicConfig(level=logging.INFO)
    main()
