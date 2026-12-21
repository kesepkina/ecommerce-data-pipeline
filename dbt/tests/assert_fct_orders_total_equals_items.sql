select o.order_id
from {{ ref('fct_orders') }} o
join (
    select order_id, sum(total_amount) as amt
    from {{ ref('fct_order_items') }}
    group by order_id
) i using (order_id)
where abs(o.total_amount - i.amt) > 0.01