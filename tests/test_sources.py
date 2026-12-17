# Unit tests for all 5 ingestion sources (mocked HTTP)
import gzip
import io
from unittest.mock import MagicMock, patch

import pytest
from dlt.extract.exceptions import ResourceExtractionError

from ingestion.sources import (
    fetch_airbnb_calendar, 
    fetch_airbnb_listings, 
    fetch_autobahn_events,
    fetch_german_holidays,
    fetch_live_traffic_flow,
    fetch_open_meteo_weather
)
from ingestion.sources.fetch_airbnb import DROPPED_PII_COLS

def _make_gzipped_csv_response(csv_text: str) -> MagicMock:
    """Helper to mock a streamed .csv.gz HTTP response."""
    buf = io.BytesIO()
    with gzip.GzipFile(fileobj=buf, mode="wb") as gz:
        gz.write(csv_text.encode("utf-8"))
    buf.seek(0)

    mock_resp = MagicMock()
    mock_resp.raw = buf
    mock_resp.__enter__.return_value = mock_resp
    mock_resp.__exit__.return_value = None
    return mock_resp


@patch("ingestion.sources.fetch_holidays.get_retry_session")
def test_fetch_german_holidays(mock_session_fn):
    mock_session = MagicMock()
    mock_session.get.return_value.json.return_value = [
        {
            "date": "2026-10-03",
            "localName": "Tag der Deutschen Einheit",
            "name": "German Unity Day",
            "countryCode": "DE",
        }
    ]
    mock_session_fn.return_value = mock_session

    rows = list(fetch_german_holidays(years=[2026]))
    assert len(rows) == 1
    assert rows[0]["date"].isoformat() == "2026-10-03"
    assert "_ingested_at" in rows[0]
    mock_session.get.assert_called_once_with(
        "https://date.nager.at/api/v3/PublicHolidays/2026/DE",
        timeout=15,
    )


@patch("ingestion.sources.fetch_weather.get_retry_session")
def test_fetch_open_meteo_weather_flattens_arrays(mock_session_fn):
    mock_session = MagicMock()
    mock_session.get.return_value.json.return_value = {
        "latitude": 52.52,
        "longitude": 13.41,
        "hourly": {
            "time": ["2026-12-14T10:00", "2026-12-14T11:00"],
            "temperature_2m": [2.5, 3.1],
            "precipitation": [0.0, 1.4],
            "rain": [0.0, 1.4],
            "snowfall": [0.0, 0.0],
            "wind_speed_10m": [14.0, 18.5],
            "weather_code": [0, 1],
        },
    }
    mock_session_fn.return_value = mock_session

    locations = [{"zone_id": "berlin_center", "lat": 52.52, "lon": 13.405}]
    rows = list(fetch_open_meteo_weather(locations=locations, past_days=1, forecast_days=1))

    assert len(rows) == 2
    assert rows[0]["zone_id"] == "berlin_center"
    assert rows[1]["rain_mm"] == 1.4
    mock_session.get.assert_called_once()
    assert mock_session.get.call_args.args[0] == "https://api.open-meteo.com/v1/forecast"


@patch("ingestion.sources.fetch_airbnb.get_retry_session")
def test_fetch_airbnb_listings_projects_columns(mock_session_fn):
    csv_data = (
        "id,host_id,neighbourhood_cleansed,latitude,longitude,room_type,accommodates,"
        "price,number_of_reviews,unwanted_bio_col\n"
        "101,5001,Neukölln,52.48,13.43,Entire home/apt,4,$95.00,12,"
        "Very long scraped HTML description\n"
    )
    mock_session = MagicMock()
    mock_session.get.return_value = _make_gzipped_csv_response(csv_data)
    mock_session_fn.return_value = mock_session

    rows = list(fetch_airbnb_listings(city_path="germany/be/berlin", snapshot_date="2026-09-19"))
    assert len(rows) == 1
    assert rows[0]["id"] == "101"
    assert rows[0]["neighbourhood_cleansed"] == "Neukölln"
    assert "unwanted_bio_col" not in rows[0]
    assert mock_session.get.call_args.args[0] == (
        "https://data.insideairbnb.com/germany/be/berlin/"
        "2026-09-19/data/listings.csv.gz"
    )


@patch("ingestion.sources.fetch_airbnb.get_retry_session")
def test_fetch_airbnb_listings_rejects_missing_header_columns(mock_session_fn):
    mock_session = MagicMock()
    mock_session.get.return_value = _make_gzipped_csv_response("id,host_id\n")
    mock_session_fn.return_value = mock_session

    with pytest.raises(ResourceExtractionError, match="missing required columns"):
        list(
            fetch_airbnb_listings(
                city_path="germany/be/berlin",
                snapshot_date="2026-09-19",
            )
        )


@patch("ingestion.sources.fetch_airbnb.get_retry_session")
def test_fetch_airbnb_listings_strips_pii(mock_session_fn):
    csv_data = (
        "id,host_id,host_name,host_about,neighbourhood_cleansed,latitude,longitude,"
        "room_type,accommodates,price,number_of_reviews\n"
        "101,5001,Anna Schmidt,I live on Main St 5,Neukölln,52.48,13.43,Entire home/apt,4,$95.00,12\n"
    )
    mock_session = MagicMock()
    mock_session.get.return_value = _make_gzipped_csv_response(csv_data)
    mock_session_fn.return_value = mock_session

    rows = list(fetch_airbnb_listings(city_path="germany/be/berlin", snapshot_date="2026-09-19"))
    assert len(rows) == 1
    assert DROPPED_PII_COLS.isdisjoint(rows[0].keys()), "PII columns leaked past ingestion filter!"


@patch("ingestion.sources.fetch_airbnb.get_retry_session")
def test_fetch_airbnb_calendar_enforces_horizon_cutoff(mock_session_fn):
    csv_data = (
        "listing_id,date,available,price,minimum_nights\n"
        "101,2026-10-01,f,$110.00,2\n"
        "101,2027-08-01,t,$120.00,2\n"  # Beyond 180-day cutoff from 2026-09-19
    )
    mock_session = MagicMock()
    mock_session.get.return_value = _make_gzipped_csv_response(csv_data)
    mock_session_fn.return_value = mock_session

    rows = list(
        fetch_airbnb_calendar(
            city_path="germany/be/berlin",
            snapshot_date="2026-09-19",
            max_horizon_days=180,
        )
    )
    assert len(rows) == 1
    assert rows[0]["date"].isoformat() == "2026-10-01"
    assert rows[0]["available"] == "f"
    assert mock_session.get.call_args.args[0] == (
        "https://data.insideairbnb.com/germany/be/berlin/"
        "2026-09-19/data/calendar.csv.gz"
    )


@patch("ingestion.sources.fetch_airbnb.get_retry_session")
def test_fetch_airbnb_calendar_accepts_missing_optional_columns(mock_session_fn):
    mock_session = MagicMock()
    mock_session.get.return_value = _make_gzipped_csv_response(
        "listing_id,date,available\n101,2026-10-01,t\n"
    )
    mock_session_fn.return_value = mock_session

    rows = list(
        fetch_airbnb_calendar(
            city_path="germany/be/berlin",
            snapshot_date="2026-09-19",
        )
    )

    assert len(rows) == 1
    assert rows[0]["price"] is None
    assert rows[0]["minimum_nights"] is None


@patch("ingestion.sources.fetch_autobahn.get_retry_session")
def test_fetch_autobahn_events(mock_session_fn):
    mock_session = MagicMock()
    mock_session.get.return_value.json.side_effect = [
        {
            "roadworks": [
                {
                    "identifier": "rw-1",
                    "title": "A100 Baustelle",
                    "isBlocked": "false",
                    "coordinate": {"lat": "52.47", "long": "13.38"},
                    "description": ["Lane closed", "Delay 15 min"],
                }
            ]
        },
        {"closure": []},
        {"warning": []},
    ]
    mock_session_fn.return_value = mock_session

    rows = list(fetch_autobahn_events(roads=["A100"]))
    assert len(rows) == 1
    assert rows[0]["event_id"] == "rw-1"
    assert rows[0]["is_blocked"] is False
    assert rows[0]["lat"] == 52.47
    assert mock_session.get.call_args_list[0].args[0] == (
        "https://verkehr.autobahn.de/o/autobahn/A100/services/roadworks"
    )
    assert rows[0]["description"] == "Lane closed | Delay 15 min"


@patch("ingestion.sources.fetch_autobahn.get_retry_session")
def test_fetch_autobahn_missing_event_type_is_structural(mock_session_fn):
    mock_session = MagicMock()
    mock_session.get.return_value.json.return_value = {"unexpected": []}
    mock_session_fn.return_value = mock_session

    with pytest.raises(ResourceExtractionError, match="missing its expected key"):
        list(fetch_autobahn_events(roads=["A100"]))


@patch("ingestion.sources.fetch_traffic.get_retry_session")
def test_fetch_live_traffic_flow_calculates_congestion(mock_session_fn):
    mock_session = MagicMock()
    mock_session.get.return_value.json.return_value = {
        "flowSegmentData": {
            "frc": "FRC1",
            "currentSpeed": 25,
            "freeFlowSpeed": 50,
            "currentTravelTime": 120,
            "freeFlowTravelTime": 60,
            "roadClosure": False,
            "confidence": 0.98,
        }
    }
    mock_session_fn.return_value = mock_session

    checkpoints = [{"checkpoint_id": "mitte_alex", "district": "Mitte", "lat": 52.52, "lon": 13.41}]
    rows = list(fetch_live_traffic_flow(checkpoints=checkpoints, api_key="fake-key"))

    assert len(rows) == 1
    assert rows[0]["congestion_ratio"] == 0.5
    assert rows[0]["road_closure"] is False
    assert mock_session.get.call_args.args[0] == (
        "https://api.tomtom.com/traffic/services/4/flowSegmentData/relative/10/json"
    )
