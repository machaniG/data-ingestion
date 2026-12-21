/*

Live Re-Routing & SLA Delay Alerts
Joins district demand surges with live TomTom traffic speeds and Autobahn closures to trigger re-route alerts
*/

{{
    config(
        unique_key=['checkpoint_id', 'observed_hour'],
        partition_by={'field': 'observed_date', 'data_type': 'date'},
        cluster_by=['district', 'reroute_recommended']
    )
}}

SELECT
    t.checkpoint_id,
    t.district,
    DATE(t.observed_hour) AS observed_date,
    t.observed_hour,
    t.current_speed_kmph,
    t.free_flow_speed_kmph,
    t.delay_minutes,
    t.congestion_ratio,
    t.is_road_closed,
    COALESCE(a.active_highway_closures, 0) AS berlin_ring_closures,
    d.surge_tier AS district_demand_tier,
    d.order_surge_index,
    -- Trigger dynamic re-route when high demand meets severe congestion or corridor closure
    COALESCE(
        t.is_roade_closed
        OR COALESCE(t.congestion_ratio, 0.0) >= 0.40
        OR COALESCE(a.active_highway_closures, 0) > 0
        OR (d.surge_tier IN ('HIGH', 'CRITICAL') AND COALESCE(t.congestion_ratio, 0.0) >= 0.25),
        FALSE
    ) AS reroute_recommended
    
FROM {{ ref('stg_traffic') }} t
LEFT JOIN {{ ref('dim_geo_zones') }} z
    ON t.district = z.district
LEFT JOIN {{ ref('int_autobahn_daily_disruptions') }} a
    ON DATE(t.observed_hour) = a.snapshot_date
    AND z.primary_autobahn_corridor = a.road_id
LEFT JOIN {{ ref('fct_zone_demand_forecast') }} d
    ON t.district = d.district
    AND t.observed_hour = d.forecast_hour
{% if is_incremental() %}
WHERE t.observed_hour >= TIMESTAMP_SUB(CURRENT_TIMESTAMP(), INTERVAL 3 HOUR)
{% endif %}
