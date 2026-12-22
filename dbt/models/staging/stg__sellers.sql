WITH source AS (
    SELECT * FROM {{ source('olist', 'sellers') }}
),

renamed AS (
    SELECT
        {{ clean_string('seller_id') }} AS seller_id,
        {{ to_zip('seller_zip_code_prefix') }} AS zip_code_prefix,
        lower({{ clean_string('seller_city') }}) AS city,
        upper({{ clean_string('seller_state') }}) AS state
    FROM source
)

SELECT * FROM renamed
