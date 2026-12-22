WITH source AS (
    SELECT * FROM {{ source('olist', 'order_items') }}
),

renamed AS (
    SELECT
        {{ clean_string('order_id') }} AS order_id,
        {{ to_int('order_item_id') }} AS order_item_id,
        {{ clean_string('product_id') }} AS product_id,
        {{ clean_string('seller_id') }} AS seller_id,
        {{ to_ts('shipping_limit_date') }} AS shipping_limit_at,
        {{ to_numeric('price') }} AS price,
        {{ to_numeric('freight_value') }} AS freight_value
    FROM source
),

keyed AS (
    SELECT
        {{ dbt_utils.generate_surrogate_key(['order_id', 'order_item_id']) }} AS order_item_key,
        *
    FROM renamed
)

SELECT * FROM keyed
