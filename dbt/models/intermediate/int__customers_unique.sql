with customers as (
    select * from {{ ref('stg__customers') }}
),

orders as (
    select order_id, customer_id, purchased_at, order_status
    from {{ ref('stg__orders') }}
),

customer_orders as (
    select
        c.customer_unique_id,
        c.zip_code_prefix,
        c.city,
        c.state,
        o.order_id,
        o.purchased_at,
        o.order_status
    from customers c
    inner join orders o on c.customer_id = o.customer_id
),

latest as (
    select
        customer_unique_id,
        zip_code_prefix,
        city,
        state,
        row_number() over (
            partition by customer_unique_id
            order by purchased_at desc, order_id
        ) as rn
    from customer_orders
),

agg as (
    select
        customer_unique_id,
        count(distinct order_id)    as orders_count,
        min(purchased_at)           as first_order_at,
        max(purchased_at)           as last_order_at
    from customer_orders
    group by customer_unique_id
),

final as (
    select
        agg.customer_unique_id,
        latest.zip_code_prefix,
        latest.city,
        latest.state,
        agg.orders_count,
        agg.first_order_at,
        agg.last_order_at,
        (agg.orders_count > 1)          as is_repeat_customer
    from agg
    inner join latest
        on agg.customer_unique_id = latest.customer_unique_id
       and latest.rn = 1
)

select * from final
