SELECT
    {{ dbt_utils.generate_surrogate_key(['order_id']) }} AS order_key,
    order_id,
    {{ dbt_utils.generate_surrogate_key(['customer_unique_id']) }} AS customer_key,
    purchased_at::date AS purchase_date,

    order_status,
    purchased_at,
    approved_at,
    delivered_to_carrier_at,
    delivered_to_customer_at,
    estimated_delivery_at,

    items_count::integer AS items_count,
    items_amount::numeric(12, 2) AS items_amount,
    freight_amount::numeric(12, 2) AS freight_amount,
    total_amount::numeric(12, 2) AS total_amount,
    payment_amount::numeric(12, 2) AS payment_amount,
    main_payment_type,
    max_installments::integer AS max_installments,
    review_score::integer AS review_score,

    approval_hours::numeric(10, 2) AS approval_hours,
    delivery_days::numeric(10, 2) AS delivery_days,
    estimated_delivery_days::numeric(10, 2) AS estimated_delivery_days,
    delay_days::numeric(10, 2) AS delay_days,

    is_delivered,
    is_canceled,
    is_delayed
FROM {{ ref('int__orders_enriched') }}
