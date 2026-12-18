with source as (
    select * from {{ source('olist', 'sellers') }}
),

renamed as (
    select
        {{ clean_string('seller_id') }}                         as seller_id,
        {{ to_zip('seller_zip_code_prefix') }}                  as zip_code_prefix,
        lower({{ clean_string('seller_city') }})                as city,
        upper({{ clean_string('seller_state') }})               as state
    from source
)

select * from renamed
