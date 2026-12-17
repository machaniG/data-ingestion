from datetime import datetime, timezone
import dlt
from ingestion.utils import get_retry_session
from ingestion.validation import validate_or_quarantine
from ingestion.validation.contracts import WeatherContract


OPEN_METEO_URL = "https://api.open-meteo.com/v1/forecast"


def _raw_open_meteo_rows(locations: list[dict], past_days: int, forecast_days: int):
    session = get_retry_session()
    ingested_at = datetime.now(timezone.utc).isoformat()

    for loc in locations:
        params = {
            "latitude": loc["lat"],
            "longitude": loc["lon"],
            "hourly": "temperature_2m,precipitation,rain,snowfall,wind_speed_10m,weather_code",
            "timezone": "Europe/Berlin",
            "past_days": past_days,
            "forecast_days": forecast_days,
        }
        response = session.get(OPEN_METEO_URL, params=params, timeout=15)
        response.raise_for_status()
        data = response.json()

        hourly = data["hourly"]
        for i in range(len(hourly["time"])):
            yield {
                "zone_id": loc["zone_id"],
                "latitude": data["latitude"],
                "longitude": data["longitude"],
                "timestamp": hourly["time"][i],
                "temperature_2m": hourly["temperature_2m"][i],
                "precipitation_mm": hourly["precipitation"][i],
                "rain_mm": hourly["rain"][i],
                "snowfall_cm": hourly["snowfall"][i],
                "wind_speed_10m": hourly["wind_speed_10m"][i],
                "weather_code": hourly["weather_code"][i],
                "_ingested_at": ingested_at,
            }


@dlt.resource(
    table_name="hourly_weather",
    write_disposition="append",
    table_format="iceberg",
    columns=WeatherContract,
    schema_contract={"data_type": "evolve"},
)

def fetch_open_meteo_weather(
    locations: list[dict],
    past_days: int = 2,
    forecast_days: int = 7,
    quarantine_bucket: list[dict] | None = None,
    telemetry_bucket: list[dict] | None = None,
    run_id: str | None = None,
):
    bucket = quarantine_bucket if quarantine_bucket is not None else []
    yield from validate_or_quarantine(
        rows=_raw_open_meteo_rows(locations, past_days, forecast_days),
        contract=WeatherContract,
        source_name="hourly_weather",
        quarantine_bucket=bucket,
        telemetry_bucket=telemetry_bucket,
        run_id=run_id,
    )