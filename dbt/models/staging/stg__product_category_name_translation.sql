WITH source AS (
    SELECT * FROM {{ source('olist', 'product_category_name_translation') }}
),

renamed AS (
    SELECT
        lower({{ clean_string('product_category_name') }}) AS category_name,
        lower({{ clean_string('product_category_name_english') }}) AS category_name_english
    FROM source
)

SELECT * FROM renamed
