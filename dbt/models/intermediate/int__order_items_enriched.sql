WITH items AS (
    SELECT * FROM {{ ref('stg__order_items') }}
),

orders AS (
    SELECT
        order_id,
        customer_unique_id,
        purchased_at,
        order_status
    FROM {{ ref('int__orders_enriched') }}
),

final AS (
    SELECT
        i.order_item_key,
        i.order_id,
        i.order_item_id,
        i.product_id,
        i.seller_id,
        o.customer_unique_id,
        o.order_status,
        o.purchased_at,
        i.shipping_limit_at,
        i.price,
        i.freight_value,
        i.price + i.freight_value AS total_amount
    FROM items AS i
    INNER JOIN orders AS o ON i.order_id = o.order_id
)

SELECT * FROM final
