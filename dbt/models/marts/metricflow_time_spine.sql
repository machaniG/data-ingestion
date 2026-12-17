-- required by MetricFlow for time-series metric aggregations
{{ config(materialized='table', tags=['static']) }}

SELECT
    CAST(date_day AS DATE) AS date_day
FROM UNNEST(GENERATE_DATE_ARRAY('2025-01-01', '2028-12-31', INTERVAL 1 DAY)) AS date_day
