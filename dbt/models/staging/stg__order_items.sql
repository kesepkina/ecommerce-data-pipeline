with source as (
    select * from {{ source('olist', 'order_items') }}
),

renamed as (
    select
        {{ clean_string('order_id') }}                          as order_id,
        {{ to_int('order_item_id') }}                           as order_item_id,
        {{ clean_string('product_id') }}                        as product_id,
        {{ clean_string('seller_id') }}                         as seller_id,
        {{ to_ts('shipping_limit_date') }}                      as shipping_limit_at,
        {{ to_numeric('price') }}                               as price,
        {{ to_numeric('freight_value') }}                       as freight_value
    from source
),

keyed as (
    select
        {{ dbt_utils.generate_surrogate_key(['order_id', 'order_item_id']) }} as order_item_key,
        *
    from renamed
)

select * from keyed
