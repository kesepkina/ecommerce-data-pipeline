WITH items AS (
    SELECT
        order_id,
        sum(total_amount) AS amt
    FROM {{ ref('fct_order_items') }}
    GROUP BY order_id
)

SELECT o.order_id
FROM {{ ref('fct_orders') }} AS o
INNER JOIN items AS i ON o.order_id = i.order_id
WHERE abs(o.total_amount - i.amt) > 0.01
