with source as (
    select * from {{ source('olist', 'product_category_name_translation') }}
),

renamed as (
    select
        lower({{ clean_string('product_category_name') }})      as category_name,
        lower({{ clean_string('product_category_name_english') }}) as category_name_english
    from source
)

select * from renamed
