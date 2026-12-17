import os
import time
from dataclasses import dataclass, field
from datetime import datetime, timezone
from typing import Any


@dataclass
class SourceRunTelemetry:
    source_name: str
    contract_name: str
    run_id: str
    contract_version: str
    started_at: datetime = field(default_factory=lambda: datetime.now(timezone.utc))
    ended_at: datetime | None = None
    duration_sec: float = 0.0
    rows_read: int = 0
    rows_accepted: int = 0
    rows_quarantined: int = 0
    status: str = "SUCCESS"
    error_summary: str | None = None
    _timer_started: float = field(default_factory=time.perf_counter, repr=False)

    def finish(self, status: str | None = None, error: Exception | None = None) -> None:
        self.ended_at = datetime.now(timezone.utc)
        self.duration_sec = round(time.perf_counter() - self._timer_started, 3)
        if status:
            self.status = status
        if error:
            self.error_summary = f"{type(error).__name__}: {error}"[:1000]

    def to_record(self) -> dict[str, Any]:
        ended_at = self.ended_at or datetime.now(timezone.utc)
        return {
            "run_id": self.run_id,
            "source_name": self.source_name,
            "contract_name": self.contract_name,
            "contract_version": self.contract_version,
            "started_at": self.started_at.isoformat(),
            "ended_at": ended_at.isoformat(),
            "duration_sec": self.duration_sec,
            "rows_read": self.rows_read,
            "rows_accepted": self.rows_accepted,
            "rows_quarantined": self.rows_quarantined,
            "failure_rate": (
                round(self.rows_quarantined / self.rows_read, 4)
                if self.rows_read
                else 0.0
            ),
            "status": self.status,
            "error_summary": self.error_summary,
        }


def pipeline_run_id() -> str:
    return (
        os.getenv("INGESTION_RUN_ID")
        or os.getenv("CLOUD_RUN_EXECUTION")
        or os.getenv("GITHUB_RUN_ID")
        or f"local-{datetime.now(timezone.utc).strftime('%Y%m%dT%H%M%S%fZ')}"
    )
