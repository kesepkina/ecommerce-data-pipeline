WITH source AS (
    SELECT * FROM {{ source('olist', 'orders') }}
),

renamed AS (
    SELECT
        {{ clean_string('order_id') }} AS order_id,
        {{ clean_string('customer_id') }} AS customer_id,
        lower({{ clean_string('order_status') }}) AS order_status,
        {{ to_ts('order_purchase_timestamp') }} AS purchased_at,
        {{ to_ts('order_approved_at') }} AS approved_at,
        {{ to_ts('order_delivered_carrier_date') }} AS delivered_to_carrier_at,
        {{ to_ts('order_delivered_customer_date') }} AS delivered_to_customer_at,
        {{ to_ts('order_estimated_delivery_date') }} AS estimated_delivery_at
    FROM source
)

SELECT * FROM renamed
