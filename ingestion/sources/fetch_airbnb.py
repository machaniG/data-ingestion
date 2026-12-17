import csv
import gzip
import io
import logging
from datetime import datetime, timedelta, timezone
import dlt
from ingestion.validation.contracts import AirbnbCalendarContract, AirbnbListingContract
from ingestion.validation.pii_sanitizer import DROPPED_PII_COLS, ALLOWED_LISTING_COLS
from ingestion.utils import get_retry_session
from ingestion.validation import validate_or_quarantine
from ingestion.validation.quarantine import StructuralValidationError

logger = logging.getLogger(__name__)

INSIDE_AIRBNB_DATA_URL = "https://data.insideairbnb.com"
REQUIRED_LISTING_COLUMNS = {
    "id",
    "host_id",
    "neighbourhood_cleansed",
    "latitude",
    "longitude",
    "room_type",
    "accommodates",
    "number_of_reviews",
}
REQUIRED_CALENDAR_COLUMNS = {"listing_id", "date", "available"}


def _stream_gzipped_csv(url: str, required_columns: set[str]):
    """Streams rows from a remote .csv.gz file without loading the file into memory."""
    session = get_retry_session()
    with session.get(url, stream=True, timeout=60) as response:
        response.raise_for_status()
        with gzip.GzipFile(fileobj=response.raw) as gz_file:
            text_stream = io.TextIOWrapper(gz_file, encoding="utf-8")
            reader = csv.DictReader(text_stream)
            missing = required_columns - set(reader.fieldnames or [])
            if missing:
                raise StructuralValidationError(
                    f"Inside Airbnb CSV {url} is missing required columns: "
                    f"{sorted(missing)}"
                )
            for row in reader:
                yield row


def _raw_airbnb_listings(city_path: str, snapshot_date: str):
    url = f"{INSIDE_AIRBNB_DATA_URL}/{city_path}/{snapshot_date}/data/listings.csv.gz"
    ingested_at = datetime.now(timezone.utc).isoformat()
    pii_audit_logged = False

    for row in _stream_gzipped_csv(url, REQUIRED_LISTING_COLUMNS):
        if not pii_audit_logged:
            stripped = sorted(DROPPED_PII_COLS.intersection(row.keys()))
            logger.info(
                "GDPR Data Minimization: Stripped %d PII columns from %s/%s: %s",
                len(stripped),
                city_path,
                snapshot_date,
                stripped,
            )
            pii_audit_logged = True

        # Strict allow-list projection: only non-PII analytical attributes pass through
        sanitized = {col: row.get(col) for col in ALLOWED_LISTING_COLS}
        sanitized["city_path"] = city_path
        sanitized["snapshot_date"] = snapshot_date
        sanitized["_ingested_at"] = ingested_at
        yield sanitized


def _raw_airbnb_calendar(city_path: str, snapshot_date: str, max_horizon_days: int):
    url = f"{INSIDE_AIRBNB_DATA_URL}/{city_path}/{snapshot_date}/data/calendar.csv.gz"
    ingested_at = datetime.now(timezone.utc).isoformat()
    cutoff_date = (
        datetime.strptime(snapshot_date, "%Y-%m-%d") + timedelta(days=max_horizon_days)
    ).strftime("%Y-%m-%d")

    for row in _stream_gzipped_csv(url, REQUIRED_CALENDAR_COLUMNS):
        if row["date"] > cutoff_date:
            continue
        yield {
            "listing_id": row["listing_id"],
            "date": row["date"],
            "available": row["available"],
            "price": row.get("price"),
            "minimum_nights": row.get("minimum_nights"),
            "city_path": city_path,
            "snapshot_date": snapshot_date,
            "_ingested_at": ingested_at,
        }


@dlt.resource(
    table_name="airbnb_listings",
    write_disposition="append",
    table_format="iceberg",
    columns=AirbnbListingContract,
    schema_contract={"data_type": "evolve"},
)
def fetch_airbnb_listings(
    city_path: str,
    snapshot_date: str,
    quarantine_bucket: list[dict] | None = None,
    telemetry_bucket: list[dict] | None = None,
    run_id: str | None = None,
):
    bucket = quarantine_bucket if quarantine_bucket is not None else []
    yield from validate_or_quarantine(
        rows=_raw_airbnb_listings(city_path, snapshot_date),
        contract=AirbnbListingContract,
        source_name="airbnb_listings",
        quarantine_bucket=bucket,
        telemetry_bucket=telemetry_bucket,
        run_id=run_id,
    )


@dlt.resource(
    table_name="airbnb_calendar",
    write_disposition="append",
    table_format="iceberg",
    columns=AirbnbCalendarContract,
    schema_contract={"data_type": "evolve"},
)
def fetch_airbnb_calendar(
    city_path: str,
    snapshot_date: str,
    max_horizon_days: int = 180,
    quarantine_bucket: list[dict] | None = None,
    telemetry_bucket: list[dict] | None = None,
    run_id: str | None = None,
):
    bucket = quarantine_bucket if quarantine_bucket is not None else []
    yield from validate_or_quarantine(
        rows=_raw_airbnb_calendar(city_path, snapshot_date, max_horizon_days),
        contract=AirbnbCalendarContract,
        source_name="airbnb_calendar",
        quarantine_bucket=bucket,
        telemetry_bucket=telemetry_bucket,
        run_id=run_id,
    )
