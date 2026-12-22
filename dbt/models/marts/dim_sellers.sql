SELECT
    {{ dbt_utils.generate_surrogate_key(['seller_id']) }} AS seller_key,
    seller_id,
    zip_code_prefix,
    city,
    state,
    lat::double precision AS lat,
    lng::double precision AS lng
FROM {{ ref('int__sellers') }}
