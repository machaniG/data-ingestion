-- standardize types, clean currency strings in SQL, and deduplicate append-only streams using QUALIFY
SELECT
    CAST(listing_id AS STRING) AS listing_id,
    CAST(date AS DATE) AS stay_date,
    available = 'f' AS is_booked,
    SAFE_CAST(
        CASE
            WHEN REGEXP_CONTAINS(price, r',') AND NOT REGEXP_CONTAINS(price, r'\.')
                THEN REPLACE(REGEXP_REPLACE(price, r'[^0-9,-]', ''), ',', '.')
            ELSE REGEXP_REPLACE(price, r'[^0-9.-]', '')
        END AS NUMERIC
    ) AS nightly_price_eur,
    CAST(minimum_nights AS INT64) AS minimum_nights,
    CAST(snapshot_date AS DATE) AS snapshot_date,
    CAST(_ingested_at AS TIMESTAMP) AS ingested_at
FROM {{ source('raw_iceberg', 'airbnb_calendar') }}
QUALIFY ROW_NUMBER() OVER (
    PARTITION BY _source_record_key
    ORDER BY snapshot_date DESC, _ingested_at DESC
) = 1
