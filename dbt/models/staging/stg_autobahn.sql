-- stg_autobahn.sql
SELECT
    event_id,
    road_id,
    event_type,
    title,
    is_blocked,
    lat,
    lon,
    CAST(snapshot_date AS DATE) AS snapshot_date,
    CAST(_ingested_at AS TIMESTAMP) AS ingested_at
FROM {{ source('raw_iceberg', 'autobahn_events') }}
QUALIFY ROW_NUMBER() OVER (
    PARTITION BY _source_record_key
    ORDER BY _ingested_at DESC
) = 1
