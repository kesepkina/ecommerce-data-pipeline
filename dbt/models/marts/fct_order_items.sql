SELECT
    order_item_key,
    {{ dbt_utils.generate_surrogate_key(['order_id']) }} AS order_key,
    {{ dbt_utils.generate_surrogate_key(['customer_unique_id']) }} AS customer_key,
    {{ dbt_utils.generate_surrogate_key(['product_id']) }} AS product_key,
    {{ dbt_utils.generate_surrogate_key(['seller_id']) }} AS seller_key,
    purchased_at::date AS purchase_date,

    order_id,
    order_item_id,
    order_status,
    shipping_limit_at,
    price::numeric(12, 2) AS price,
    freight_value::numeric(12, 2) AS freight_value,
    total_amount::numeric(12, 2) AS total_amount
FROM {{ ref('int__order_items_enriched') }}
