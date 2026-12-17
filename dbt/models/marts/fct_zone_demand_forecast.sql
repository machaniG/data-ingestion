/* Predicts Delivery Order Surge by Berlin District
Combines booked Airbnb beds (is_booked = TRUE), public holidays (DE-BE), 
and hourly precipitation/temperature to score delivery demand surges
*/

{{
    config(
        unique_key=['district', 'forecast_hour'],
        partition_by={'field': 'forecast_date', 'data_type': 'date'},
        cluster_by=['district', 'surge_tier']
    )
}}

WITH daily_occupancy AS (
    SELECT
        district,
        stay_date,
        total_listings,
        booked_listings,
        occupied_visitor_beds
    FROM {{ ref('int_berlin_daily_occupancy') }} o
),

berlin_weather AS (
    SELECT
        DATE(timestamp) AS forecast_date,
        TIMESTAMP_TRUNC(CAST(timestamp AS TIMESTAMP), HOUR) AS forecast_hour,
        temperature_2m,
        precipitation_mm,
        wind_speed_10m
    FROM {{ ref('stg_weather') }}
    WHERE zone_id = 'berlin_center'
)

SELECT
    o.district,
    w.forecast_date,
    w.forecast_hour,
    o.occupied_visitor_beds,
    SAFE_DIVIDE(o.booked_listings, o.total_listings) AS occupancy_rate,
    h.date IS NOT NULL AS is_berlin_holiday,
    w.temperature_2m,
    w.precipitation_mm,
    -- Composite Delivery Surge Index (visitor density + rain/cold multiplier + holiday boost)
    ROUND(
        o.occupied_visitor_beds
        * (1 + IF(w.precipitation_mm > 0.5, 0.25, 0.0) + IF(w.temperature_2m < 3.0, 0.15, 0.0))
        * (1 + IF(h.date IS NOT NULL, 0.20, 0.0)),
        2
    ) AS order_surge_index,
    CASE
        WHEN o.occupied_visitor_beds > 4000 AND (w.precipitation_mm > 0.5 OR h.date IS NOT NULL) THEN 'CRITICAL'
        WHEN o.occupied_visitor_beds > 2500 THEN 'HIGH'
        WHEN o.occupied_visitor_beds > 1000 THEN 'MEDIUM'
        ELSE 'LOW'
    END AS surge_tier
FROM daily_occupancy o
INNER JOIN berlin_weather w
    ON o.stay_date = w.forecast_date
LEFT JOIN {{ ref('stg_holidays') }} h
    ON o.stay_date = h.date
    AND (h.counties IS NULL OR 'DE-BE' IN UNNEST(JSON_VALUE_ARRAY(h.counties)))
{% if is_incremental() %}
WHERE w.forecast_date >= DATE_SUB(CURRENT_DATE(), INTERVAL 1 DAY)
{% endif %}
