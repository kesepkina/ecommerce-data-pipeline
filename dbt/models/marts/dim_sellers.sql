select
    {{ dbt_utils.generate_surrogate_key(['seller_id']) }}  as seller_key,
    seller_id,
    zip_code_prefix,
    city,
    state,
    lat::double precision                                   as lat,
    lng::double precision                                   as lng
from {{ ref('int__sellers') }}
