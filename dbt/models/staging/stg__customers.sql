with source as (
    select * from {{ source('olist', 'customers') }}
),

renamed as (
    select
        {{ clean_string('customer_id') }}                       as customer_id,
        {{ clean_string('customer_unique_id') }}                as customer_unique_id,
        {{ to_zip('customer_zip_code_prefix') }}                as zip_code_prefix,
        lower({{ clean_string('customer_city') }})              as city,
        upper({{ clean_string('customer_state') }})             as state
    from source
)

select * from renamed
