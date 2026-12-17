-- Cleans the raw currency price string ("$1,250.00" → NUMERIC), casts "t"/"f" superhost flags to BOOL, and deduplicates across snapshots
SELECT
    CAST(id AS STRING) AS id,
    CAST(host_id AS STRING) AS host_id,
    host_is_superhost = 't' AS is_superhost,
    neighbourhood_cleansed AS neighbourhood,
    COALESCE(neighbourhood_group_cleansed, 'Unknown') AS neighbourhood_group_cleansed,
    CAST(latitude AS FLOAT64) AS latitude,
    CAST(longitude AS FLOAT64) AS longitude,
    property_type,
    room_type,
    CAST(accommodates AS INT64) AS accommodates,
    SAFE_CAST(bedrooms AS INT64) AS bedrooms,
    SAFE_CAST(beds AS INT64) AS beds,
    SAFE_CAST(
        CASE
            WHEN REGEXP_CONTAINS(price, r',') AND NOT REGEXP_CONTAINS(price, r'\.')
                THEN REPLACE(REGEXP_REPLACE(price, r'[^0-9,-]', ''), ',', '.')
            ELSE REGEXP_REPLACE(price, r'[^0-9.-]', '')
        END AS NUMERIC
    ) AS listed_price_eur,
    CAST(number_of_reviews AS INT64) AS number_of_reviews,
    SAFE_CAST(review_scores_rating AS FLOAT64) AS review_scores_rating,
    city_path,
    CAST(snapshot_date AS DATE) AS snapshot_date,
    CAST(_ingested_at AS TIMESTAMP) AS ingested_at
FROM {{ source('raw_iceberg', 'airbnb_listings') }}
QUALIFY ROW_NUMBER() OVER (
    PARTITION BY _source_record_key
    ORDER BY snapshot_date DESC, _ingested_at DESC
) = 1
