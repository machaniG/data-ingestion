from datetime import date, datetime
from typing import Literal, Optional
from pydantic import BaseModel, ConfigDict, Field, field_validator


class IngestionContract(BaseModel):
    model_config = ConfigDict(extra="allow")


class HolidayContract(IngestionContract):
    date: date
    localName: str
    name: str
    countryCode: str = Field(min_length=2, max_length=2)
    global_holiday: Optional[bool] = Field(default=True, alias="global")
    counties: Optional[list[str]] = None
    ingested_at: datetime = Field(alias="_ingested_at")


class WeatherContract(IngestionContract):
    zone_id: str
    latitude: float = Field(ge=-90.0, le=90.0)
    longitude: float = Field(ge=-180.0, le=180.0)
    timestamp: datetime
    temperature_2m: float = Field(ge=-60.0, le=60.0)
    precipitation_mm: float = Field(ge=0.0)
    rain_mm: float = Field(ge=0.0)
    snowfall_cm: float = Field(ge=0.0)
    wind_speed_10m: float = Field(ge=0.0)
    weather_code: int
    ingested_at: datetime = Field(alias="_ingested_at")


class TrafficFlowContract(IngestionContract):
    checkpoint_id: str = Field(description="Unique Berlin road sensor identifier from config.py")
    observed_at: datetime
    district: str
    lat: float = Field(ge=-90.0, le=90.0)
    lon: float = Field(ge=-180.0, le=180.0)
    road_class: Optional[str] = None
    current_speed_kmph: int = Field(ge=0, le=300)
    free_flow_speed_kmph: int = Field(gt=0, le=300)
    current_travel_time_sec: int = Field(ge=0)
    free_flow_travel_time_sec: int = Field(gt=0)
    congestion_ratio: Optional[float] = Field(default=None, le=1.0,
                                              description="Normalized slowdown ratio: 1 - (current_speed / free_flow_speed)")
    road_closure: bool
    confidence: Optional[float] = Field(default=None, ge=0.0, le=1.0)
    ingested_at: datetime = Field(alias="_ingested_at")


class AutobahnContract(IngestionContract):
    event_id: str = Field(min_length=1)
    road_id: str = Field(pattern=r"^A\d+$")  # Enforces valid Autobahn format e.g. A10, A100
    event_type: Literal["roadworks", "closure", "warning"]
    snapshot_date: date
    title: Optional[str] = None
    subtitle: Optional[str] = None
    is_blocked: bool
    start_timestamp: Optional[str] = None
    lat: Optional[float] = Field(default=None, ge=45.0, le=56.0)
    lon: Optional[float] = Field(default=None, ge=5.0, le=16.0)
    description: Optional[str] = None
    ingested_at: datetime = Field(alias="_ingested_at")


class AirbnbListingContract(IngestionContract):
    id: str = Field(min_length=1)
    host_id: str = Field(min_length=1)
    host_is_superhost: Optional[str] = None  # 't', 'f', or empty string in raw CSV
    neighbourhood_cleansed: str
    neighbourhood_group_cleansed: Optional[str] = None
    latitude: float = Field(ge=-90.0, le=90.0)
    longitude: float = Field(ge=-180.0, le=180.0)
    property_type: Optional[str] = None
    room_type: str
    accommodates: int = Field(ge=1)
    bedrooms: Optional[float] = None
    beds: Optional[float] = None
    price: Optional[str] = None  # Raw '$120.00' string; cast to NUMERIC in dbt staging
    number_of_reviews: int = Field(ge=0)
    review_scores_rating: Optional[float] = None
    city_path: str
    snapshot_date: date
    ingested_at: datetime = Field(alias="_ingested_at")

    @field_validator("bedrooms", "beds", "review_scores_rating", mode="before")
    @classmethod
    def empty_str_to_none(cls, v):
        """Converts empty CSV cells ('') to None before float casting."""
        return None if v == "" else v


class AirbnbCalendarContract(IngestionContract):
    listing_id: str = Field(min_length=1)
    date: date
    available: Literal["t", "f"]
    price: Optional[str] = None
    minimum_nights: Optional[int] = None
    city_path: str
    snapshot_date: date
    ingested_at: datetime = Field(alias="_ingested_at")

    @field_validator("minimum_nights", mode="before")
    @classmethod
    def empty_int_to_none(cls, v):
        return None if v == "" else v
