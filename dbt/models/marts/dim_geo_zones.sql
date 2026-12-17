--stores descriptive geographic attributes
{{
    config(
        materialized='table',
        tags=['static']
    )
}}

WITH districts AS (
    SELECT DISTINCT
        neighbourhood_group_cleansed AS district,
        ROUND(AVG(latitude), 5) AS centroid_lat,
        ROUND(AVG(longitude), 5) AS centroid_lon
    FROM {{ ref('stg_airbnb_listing') }}
    WHERE neighbourhood_group_cleansed != 'Unknown'
    GROUP BY 1
),

corridor_mapping AS (
    SELECT 'Mitte' AS district, 'A100' AS primary_autobahn, 'Central Urban Core' AS logistics_zone UNION ALL
    SELECT 'Friedrichshain-Kreuzberg', 'A100', 'East-Central Urban Core' UNION ALL
    SELECT 'Neukölln', 'A113', 'Southeast BER / A10 South Corridor' UNION ALL
    SELECT 'Tempelhof-Schöneberg', 'A100', 'South Ring / Ludwigsfelde A10 Feeder' UNION ALL
    SELECT 'Charlottenburg-Wilmersdorf', 'A115', 'West AVUS / A10 West Corridor' UNION ALL
    SELECT 'Pankow', 'A114', 'North Ring / A10 North Corridor'
)

SELECT
    {{ dbt_utils.generate_surrogate_key(['d.district']) }} AS geo_zone_sk,
    d.district,
    COALESCE(m.primary_autobahn, 'A10') AS primary_autobahn_corridor,
    COALESCE(m.logistics_zone, 'Outer Berlin Ring') AS logistics_zone,
    d.centroid_lat,
    d.centroid_lon
FROM districts d
LEFT JOIN corridor_mapping m
    ON d.district = m.district
