# # Nager.Date dlt resource
from datetime import datetime, timezone
import dlt
from ingestion.utils import get_retry_session
from ingestion.validation import validate_or_quarantine
from ingestion.validation.contracts import HolidayContract
from ingestion.validation.quarantine import StructuralValidationError

NAGER_HOLIDAYS_URL = "https://date.nager.at/api/v3/PublicHolidays"


def raw_german_holidays(years: list[int]):
    """Pulls official German public holidays from Nager.Date API into GCS Iceberg."""
    session = get_retry_session()
    ingested_at = datetime.now(timezone.utc).isoformat()

    for year in years:
        url = f"{NAGER_HOLIDAYS_URL}/{year}/DE"
        response = session.get(url, timeout=15)
        response.raise_for_status()

        payload = response.json()
        if not isinstance(payload, list):
            raise StructuralValidationError(
                f"Nager.Date response for {year} must be a list of holiday records"
            )
        for holiday in payload:
            holiday["_ingested_at"] = ingested_at
            yield holiday

@dlt.resource(
    table_name="public_holidays",
    write_disposition="replace",
    table_format="iceberg", 
    columns=HolidayContract,
    schema_contract={"data_type": "evolve"},
)

def fetch_german_holidays(
    years: list[int],
    quarantine_bucket: list[dict] | None = None,
    telemetry_bucket: list[dict] | None = None,
    run_id: str | None = None,
):
    bucket = quarantine_bucket if quarantine_bucket is not None else []
    yield from validate_or_quarantine(
        rows=raw_german_holidays(years),
        contract=HolidayContract,
        source_name="public_holidays",
        quarantine_bucket=bucket,
        telemetry_bucket=telemetry_bucket,
        run_id=run_id,
    ) 