--Normalizes hourly weather timestamps, casts numeric metrics cleanly, and 
-- deduplicates overlapping forecast windows per zone_id and timestamp
SELECT
    zone_id,
    CAST(latitude AS FLOAT64) AS latitude,
    CAST(longitude AS FLOAT64) AS longitude,
    CAST(timestamp AS TIMESTAMP) AS timestamp,
    TIMESTAMP_TRUNC(CAST(timestamp AS TIMESTAMP), HOUR) AS forecast_hour,
    CAST(temperature_2m AS FLOAT64) AS temperature_2m,
    CAST(precipitation_mm AS FLOAT64) AS precipitation_mm,
    CAST(rain_mm AS FLOAT64) AS rain_mm,
    CAST(snowfall_cm AS FLOAT64) AS snowfall_cm,
    CAST(wind_speed_10m AS FLOAT64) AS wind_speed_10m,
    CAST(weather_code AS INT64) AS weather_code,
    CAST(_ingested_at AS TIMESTAMP) AS ingested_at
FROM {{ source('raw_iceberg', 'hourly_weather') }}
QUALIFY ROW_NUMBER() OVER (
    PARTITION BY _source_record_key
    ORDER BY _ingested_at DESC
) = 1
