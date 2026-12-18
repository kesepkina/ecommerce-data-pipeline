with source as (
    select * from {{ source('olist', 'products') }}
),

renamed as (
    select
        {{ clean_string('product_id') }}                        as product_id,
        lower({{ clean_string('product_category_name') }})      as category_name,
        {{ to_int('product_name_lenght') }}                     as name_length,
        {{ to_int('product_description_lenght') }}              as description_length,
        {{ to_int('product_photos_qty') }}                      as photos_qty,
        {{ to_int('product_weight_g') }}                        as weight_g,
        {{ to_int('product_length_cm') }}                       as length_cm,
        {{ to_int('product_height_cm') }}                       as height_cm,
        {{ to_int('product_width_cm') }}                        as width_cm
    from source
)

select * from renamed
