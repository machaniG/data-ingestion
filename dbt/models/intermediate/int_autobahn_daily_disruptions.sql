SELECT
    snapshot_date,
    road_id,
    COUNTIF(event_type = 'closure' OR is_blocked) AS active_highway_closures,
    COUNTIF(event_type = 'roadworks') AS active_highway_roadworks,
    COUNTIF(event_type = 'warning') AS active_highway_warnings
FROM {{ ref('stg_autobahn') }}
GROUP BY 1, 2
