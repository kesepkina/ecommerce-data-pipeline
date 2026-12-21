with orders as (
    select * from {{ ref('stg__orders') }}
),

customers as (
    select customer_id, customer_unique_id, zip_code_prefix, city, state
    from {{ ref('stg__customers') }}
),

items as (
    select * from {{ ref('int__order_items_agg') }}
),

payments as (
    select * from {{ ref('int__order_payments_agg') }}
),

reviews as (
    select order_id, review_score, has_comment
    from {{ ref('int__order_reviews_dedup') }}
),

final as (
    select
        o.order_id,
        o.customer_id,
        c.customer_unique_id,
        c.state                                         as customer_state,
        c.city                                          as customer_city,
        c.zip_code_prefix                               as customer_zip_code_prefix,

        o.order_status,
        o.purchased_at,
        o.approved_at,
        o.delivered_to_carrier_at,
        o.delivered_to_customer_at,
        o.estimated_delivery_at,

        -- суммы
        coalesce(i.items_count, 0)                      as items_count,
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
        (o.order_status = 'delivered')                  as is_delivered,
        (o.order_status in ('canceled', 'unavailable')) as is_canceled,

        -- метрики сроков (в днях, дробные)
        extract(epoch from (o.approved_at - o.purchased_at)) / 3600.0
                                                        as approval_hours,
        extract(epoch from (o.delivered_to_customer_at - o.purchased_at)) / 86400.0
                                                        as delivery_days,
        extract(epoch from (o.estimated_delivery_at - o.purchased_at)) / 86400.0
                                                        as estimated_delivery_days,
        extract(epoch from (o.delivered_to_customer_at - o.estimated_delivery_at)) / 86400.0
                                                        as delay_days,
        coalesce(o.delivered_to_customer_at > o.estimated_delivery_at, false)
                                                        as is_delayed
    from orders o
    left join customers c on o.customer_id = c.customer_id
    left join items     i on o.order_id    = i.order_id
    left join payments  p on o.order_id    = p.order_id
    left join reviews   r on o.order_id    = r.order_id
)

select * from final
