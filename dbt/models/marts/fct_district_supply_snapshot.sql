-- store additive totals (total_active_listings, total_visitor_bed_capacity, total_listed_nightly_eur) in this model 
-- so the Semantic Layer can compute weighted averages cleanly across any combination of districts
{{
    config(
        materialized='table',
        tags=['static']
    )
}}

SELECT
    neighbourhood_group_cleansed AS district,
    snapshot_date,
    COUNT(DISTINCT id) AS total_active_listings,
    SUM(accommodates) AS total_visitor_bed_capacity,
    SUM(listed_price_eur) AS total_listed_nightly_eur
FROM {{ ref('stg_airbnb_listing') }}
WHERE neighbourhood_group_cleansed != 'Unknown'
GROUP BY 1, 2
