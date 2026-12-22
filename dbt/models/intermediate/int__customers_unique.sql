WITH customers AS (
    SELECT * FROM {{ ref('stg__customers') }}
),

orders AS (
    SELECT
        order_id,
        customer_id,
        purchased_at,
        order_status
    FROM {{ ref('stg__orders') }}
),

customer_orders AS (
    SELECT
        c.customer_unique_id,
        c.zip_code_prefix,
        c.city,
        c.state,
        o.order_id,
        o.purchased_at,
        o.order_status
    FROM customers AS c
    INNER JOIN orders AS o ON c.customer_id = o.customer_id
),

latest AS (
    SELECT
        customer_unique_id,
        zip_code_prefix,
        city,
        state,
        row_number() OVER (
            PARTITION BY customer_unique_id
            ORDER BY purchased_at DESC, order_id ASC
        ) AS rn
    FROM customer_orders
),

agg AS (
    SELECT
        customer_unique_id,
        count(DISTINCT order_id) AS orders_count,
        min(purchased_at) AS first_order_at,
        max(purchased_at) AS last_order_at
    FROM customer_orders
    GROUP BY customer_unique_id
),

final AS (
    SELECT
        agg.customer_unique_id,
        latest.zip_code_prefix,
        latest.city,
        latest.state,
        agg.orders_count,
        agg.first_order_at,
        agg.last_order_at,
        (agg.orders_count > 1) AS is_repeat_customer
    FROM agg
    INNER JOIN latest
        ON
            agg.customer_unique_id = latest.customer_unique_id
            AND latest.rn = 1
)

SELECT * FROM final
