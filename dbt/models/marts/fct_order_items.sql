select
    order_item_key,
    {{ dbt_utils.generate_surrogate_key(['order_id']) }}              as order_key,
    {{ dbt_utils.generate_surrogate_key(['customer_unique_id']) }}    as customer_key,
    {{ dbt_utils.generate_surrogate_key(['product_id']) }}            as product_key,
    {{ dbt_utils.generate_surrogate_key(['seller_id']) }}             as seller_key,
    purchased_at::date                                                as purchase_date,

    order_id,
    order_item_id,
    order_status,
    shipping_limit_at,
    price::numeric(12,2)                                              as price,
    freight_value::numeric(12,2)                                      as freight_value,
    total_amount::numeric(12,2)                          as total_amount
from {{ ref('int__order_items_enriched') }}
