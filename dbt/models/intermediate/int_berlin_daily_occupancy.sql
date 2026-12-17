-- heavy listing-to-calendar aggregation
SELECT
    l.neighbourhood_group_cleansed AS district,
    c.stay_date,
    COUNT(DISTINCT c.listing_id) AS total_listings,
    COUNT(DISTINCT IF(c.is_booked, c.listing_id, NULL)) AS booked_listings,
    SUM(IF(c.is_booked, l.accommodates, 0)) AS occupied_visitor_beds
FROM {{ ref('stg_airbnb_calendar') }} c
INNER JOIN {{ ref('stg_airbnb_listing') }} l
    ON c.listing_id = l.id
GROUP BY 1, 2
