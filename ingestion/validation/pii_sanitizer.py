# GDPR Data Minimization: Explicitly classify and strip direct/indirect PII at ingestion
# reusable sanitizer so any future source can enforce GDPR data minimization consistently
DROPPED_PII_COLS = {
    "host_name",
    "host_about",
    "host_location",
    "host_thumbnail_url",
    "host_picture_url",
    "host_verifications",
    "listing_url",
    "picture_url",
    "description",
    "neighborhood_overview",
}

ALLOWED_LISTING_COLS = {
    "id",
    "host_id",  # Pseudonymous platform identifier (non-PII)
    "host_is_superhost",
    "neighbourhood_cleansed",
    "neighbourhood_group_cleansed",
    "latitude",
    "longitude",
    "property_type",
    "room_type",
    "accommodates",
    "bedrooms",
    "beds",
    "price",
    "number_of_reviews",
    "review_scores_rating",
}

QUARANTINE_PII_KEYS = DROPPED_PII_COLS | {
    "email",
    "phone",
    "phone_number",
    "telephone",
    "address",
    "first_name",
    "last_name",
    "full_name",
    "profile_url",
}


def sanitize_quarantine_payload(value):
    return sanitize_payload(value)


def sanitize_payload(value, source_name: str | None = None):
    pii_keys = QUARANTINE_PII_KEYS
    if source_name not in {"airbnb_listings", "airbnb_calendar"}:
        pii_keys = pii_keys - DROPPED_PII_COLS
    if isinstance(value, dict):
        return {
            key: sanitize_payload(item, source_name=source_name)
            for key, item in value.items()
            if key.lower() not in pii_keys
        }
    if isinstance(value, list):
        return [sanitize_payload(item, source_name=source_name) for item in value]
    return value