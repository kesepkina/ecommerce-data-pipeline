{{ config(materialized='table') }}

SELECT
    zip_code_prefix,
    avg(lat) AS lat,
    avg(lng) AS lng,
    mode() WITHIN GROUP (ORDER BY city) AS city,
    mode() WITHIN GROUP (ORDER BY state) AS state,
    count(*) AS points_count
FROM {{ ref('stg__geolocation') }}
GROUP BY zip_code_prefix
