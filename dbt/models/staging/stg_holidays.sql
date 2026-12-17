-- Standardizes German public holiday dates and keeps federal/Berlin-specific state applicability
SELECT
    CAST(date AS DATE) AS date,
    localName AS local_name,
    name AS holiday_name,
    countryCode AS country_code,
    COALESCE(global, TRUE) AS is_nationwide_holiday,
    counties,
    CAST(_ingested_at AS TIMESTAMP) AS ingested_at
FROM {{ source('raw_iceberg', 'public_holidays') }}
QUALIFY ROW_NUMBER() OVER (
    PARTITION BY date, countryCode
    ORDER BY _ingested_at DESC
) = 1
