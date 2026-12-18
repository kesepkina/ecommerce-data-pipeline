with source as (
    select * from {{ source('olist', 'geolocation') }}
),

renamed as (
    select
        {{ to_zip('geolocation_zip_code_prefix') }}             as zip_code_prefix,
        {{ clean_string('geolocation_lat') }}::double precision as lat,
        {{ clean_string('geolocation_lng') }}::double precision as lng,
        lower({{ clean_string('geolocation_city') }})           as city,
        upper({{ clean_string('geolocation_state') }})          as state
    from source
)

select * from renamed
