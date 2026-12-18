select
    order_id,
    count(*)                                as items_count,
    count(distinct product_id)              as distinct_products_count,
    count(distinct seller_id)               as sellers_count,
    sum(price)                              as items_amount,
    sum(freight_value)                      as freight_amount,
    sum(price + freight_value)              as total_amount
from {{ ref('stg__order_items') }}
group by order_id
