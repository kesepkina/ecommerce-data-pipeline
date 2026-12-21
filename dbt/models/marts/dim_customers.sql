with customers as (
    select * from {{ ref('int__customers_unique') }}
),

geo as (
    select zip_code_prefix, lat, lng
    from {{ ref('int__geolocation_zip') }}
),

final as (
    select
        {{ dbt_utils.generate_surrogate_key(['c.customer_unique_id']) }}  as customer_key,
        c.customer_unique_id,
        c.zip_code_prefix,
        c.city,
        c.state,
        g.lat::double precision                                           as lat,
        g.lng::double precision                                           as lng,
        c.orders_count::integer                                           as orders_count,
        c.first_order_at,
        c.last_order_at,
        c.is_repeat_customer
    from customers c
    left join geo g on c.zip_code_prefix = g.zip_code_prefix
)

select * from final
