SELECT
    order_id,
    count(*) AS items_count,
    count(DISTINCT product_id) AS distinct_products_count,
    count(DISTINCT seller_id) AS sellers_count,
    sum(price) AS items_amount,
    sum(freight_value) AS freight_amount,
    sum(price + freight_value) AS total_amount
FROM {{ ref('stg__order_items') }}
GROUP BY order_id
