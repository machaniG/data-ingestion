# # Nager.Date dlt resource
from datetime import datetime, timezone
import dlt
from ingestion.utils import get_retry_session, validate_or_quarantine
from ingestion.contracts.contracts import HolidayContract

NAGER_HOLIDAYS_URL = "https://date.nager.at/api/v3/PublicHolidays"


def raw_german_holidays(years: list[int]):
    """Pulls official German public holidays from Nager.Date API into GCS Iceberg."""
    session = get_retry_session()
    ingested_at = datetime.now(timezone.utc).isoformat()

    for year in years:
        url = f"{NAGER_HOLIDAYS_URL}/{year}/DE"
        response = session.get(url, timeout=15)
        response.raise_for_status()

        for holiday in response.json():
            holiday["_ingested_at"] = ingested_at
            yield holiday

@dlt.resource(
    table_name="public_holidays",
    write_disposition="replace",
    table_format="iceberg", 
    columns=HolidayContract,
    schema_contract={"data_type": "freeze"},  # Blocks breaking type drift at ingestion
)

def fetch_german_holidays(
        years: list[int],
        quarantine_bucket: list[dict] | None = None,
):
    bucket = quarantine_bucket if quarantine_bucket is not None else []
    yield from validate_or_quarantine(
        rows = raw_german_holidays(years),
        contract=HolidayContract,
        source_name ="holidays",
        quarantine_bucket = bucket,
    ) 