#Technical Lineage & Contract Publishing
#helper injecting _ingested_at, _source_system, _pipeline_run_id, and _data_classification
import os
from datetime import datetime, timezone

def build_ingestion_metadata(source_system: str, endpoint: str) -> dict:
    """Attaches uniform technical lineage & governance metadata to every ingested batch."""
    return {
        "_ingested_at": datetime.now(timezone.utc).isoformat(),
        "_source_system": source_system,
        "_source_endpoint": endpoint,
        "_pipeline_run_id": os.getenv("GITHUB_RUN_ID") or os.getenv("CLOUD_RUN_EXECUTION", "manual"),
        "_data_classification": "public_non_pii",
    }
