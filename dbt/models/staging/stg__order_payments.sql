WITH source AS (
    SELECT * FROM {{ source('olist', 'order_payments') }}
),

renamed AS (
    SELECT
        {{ clean_string('order_id') }} AS order_id,
        {{ to_int('payment_sequential') }} AS payment_sequential,
        lower({{ clean_string('payment_type') }}) AS payment_type,
        {{ to_int('payment_installments') }} AS payment_installments,
        {{ to_numeric('payment_value') }} AS payment_value
    FROM source
),

keyed AS (
    SELECT
        {{ dbt_utils.generate_surrogate_key(['order_id', 'payment_sequential']) }}
            AS order_payment_key,
        *
    FROM renamed
)

SELECT * FROM keyed
