{{ config(materialized='table') }}

select
    zip_code_prefix,
    avg(lat)                                            as lat,
    avg(lng)                                            as lng,
    mode() within group (order by city)                 as city,
    mode() within group (order by state)                as state,
    count(*)                                            as points_count
from {{ ref('stg__geolocation') }}
group by zip_code_prefix
