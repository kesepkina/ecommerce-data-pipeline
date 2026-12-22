WITH source AS (
    SELECT * FROM {{ source('olist', 'customers') }}
),

renamed AS (
    SELECT
        {{ clean_string('customer_id') }} AS customer_id,
        {{ clean_string('customer_unique_id') }} AS customer_unique_id,
        {{ to_zip('customer_zip_code_prefix') }} AS zip_code_prefix,
        lower({{ clean_string('customer_city') }}) AS city,
        upper({{ clean_string('customer_state') }}) AS state
    FROM source
)

SELECT * FROM renamed
