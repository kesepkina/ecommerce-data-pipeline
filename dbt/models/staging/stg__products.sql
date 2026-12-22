WITH source AS (
    SELECT * FROM {{ source('olist', 'products') }}
),

renamed AS (
    SELECT
        {{ clean_string('product_id') }} AS product_id,
        lower({{ clean_string('product_category_name') }}) AS category_name,
        {{ to_int('product_name_lenght') }} AS name_length,
        {{ to_int('product_description_lenght') }} AS description_length,
        {{ to_int('product_photos_qty') }} AS photos_qty,
        {{ to_int('product_weight_g') }} AS weight_g,
        {{ to_int('product_length_cm') }} AS length_cm,
        {{ to_int('product_height_cm') }} AS height_cm,
        {{ to_int('product_width_cm') }} AS width_cm
    FROM source
)

SELECT * FROM renamed
