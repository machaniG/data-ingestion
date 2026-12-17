-- stg_traffic.sql
SELECT
    checkpoint_id,
    district,
    lat,
    lon,
    current_speed_kmph,
    free_flow_speed_kmph,
    current_travel_time_sec,
    free_flow_travel_time_sec,
    (current_travel_time_sec - free_flow_travel_time_sec) / 60.0 AS delay_minutes,
    congestion_ratio,
    road_closure AS is_road_closed,
    TIMESTAMP_TRUNC(CAST(observed_at AS TIMESTAMP), HOUR) AS observed_hour,
    CAST(_ingested_at AS TIMESTAMP) AS ingested_at
FROM {{ source('raw_iceberg', 'live_traffic_flow') }}
QUALIFY ROW_NUMBER() OVER (
    PARTITION BY _source_record_key
    ORDER BY _ingested_at DESC
) = 1