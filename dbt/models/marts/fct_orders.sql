select
    {{ dbt_utils.generate_surrogate_key(['order_id']) }}                as order_key,
    order_id,
    {{ dbt_utils.generate_surrogate_key(['customer_unique_id']) }}      as customer_key,
    purchased_at::date                                                  as purchase_date,

    order_status,
    purchased_at,
    approved_at,
    delivered_to_carrier_at,
    delivered_to_customer_at,
    estimated_delivery_at,

    items_count::integer                                                as items_count,
    items_amount::numeric(12,2)                                         as items_amount,
    freight_amount::numeric(12,2)                                       as freight_amount,
    total_amount::numeric(12,2)                                         as total_amount,
    payment_amount::numeric(12,2)                                       as payment_amount,
    main_payment_type,
    max_installments::integer                                           as max_installments,
    review_score::integer                                               as review_score,

    approval_hours::numeric(10,2)                                       as approval_hours,
    delivery_days::numeric(10,2)                                        as delivery_days,
    estimated_delivery_days::numeric(10,2)                              as estimated_delivery_days,
    delay_days::numeric(10,2)                                           as delay_days,

    is_delivered,
    is_canceled,
    is_delayed
from {{ ref('int__orders_enriched') }}
