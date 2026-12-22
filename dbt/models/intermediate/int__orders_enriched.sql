WITH orders AS (
    SELECT * FROM {{ ref('stg__orders') }}
),

customers AS (
    SELECT
        customer_id,
        customer_unique_id,
        zip_code_prefix,
        city,
        state
    FROM {{ ref('stg__customers') }}
),

items AS (
    SELECT * FROM {{ ref('int__order_items_agg') }}
),

payments AS (
    SELECT * FROM {{ ref('int__order_payments_agg') }}
),

reviews AS (
    SELECT
        order_id,
        review_score,
        has_comment
    FROM {{ ref('int__order_reviews_dedup') }}
),

final AS (
    SELECT
        o.order_id,
        o.customer_id,
        c.customer_unique_id,
        c.state AS customer_state,
        c.city AS customer_city,
        c.zip_code_prefix AS customer_zip_code_prefix,

        o.order_status,
        o.purchased_at,
        o.approved_at,
        o.delivered_to_carrier_at,
        o.delivered_to_customer_at,
        o.estimated_delivery_at,

        -- суммы
        coalesce(i.items_count, 0) AS items_count,
        i.items_amount,
        i.freight_amount,
        i.total_amount,
        p.payment_amount,
        p.main_payment_type,
        p.max_installments,

        -- отзыв
        r.review_score,
        r.has_comment,

        -- статусные флаги
        (o.order_status = 'delivered') AS is_delivered,
        (o.order_status IN ('canceled', 'unavailable')) AS is_canceled,

        -- метрики сроков (в днях, дробные)
        extract(EPOCH FROM (o.approved_at - o.purchased_at)) / 3600.0
            AS approval_hours,
        extract(EPOCH FROM (o.delivered_to_customer_at - o.purchased_at)) / 86400.0
            AS delivery_days,
        extract(EPOCH FROM (o.estimated_delivery_at - o.purchased_at)) / 86400.0
            AS estimated_delivery_days,
        extract(EPOCH FROM (o.delivered_to_customer_at - o.estimated_delivery_at)) / 86400.0
            AS delay_days,
        coalesce(o.delivered_to_customer_at > o.estimated_delivery_at, false)
            AS is_delayed
    FROM orders AS o
    LEFT JOIN customers AS c ON o.customer_id = c.customer_id
    LEFT JOIN items AS i ON o.order_id = i.order_id
    LEFT JOIN payments AS p ON o.order_id = p.order_id
    LEFT JOIN reviews AS r ON o.order_id = r.order_id
)

SELECT * FROM final
