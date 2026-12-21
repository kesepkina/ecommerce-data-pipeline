with items as (
    select * from {{ ref('stg__order_items') }}
),

orders as (
    select order_id, customer_unique_id, purchased_at, order_status
    from {{ ref('int__orders_enriched') }}
),

final as (
    select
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
        i.price + i.freight_value   as total_amount
    from items i
    inner join orders o on i.order_id = o.order_id
)

select * from final
