with source as (
    select * from {{ source('olist', 'orders') }}
),

renamed as (
    select
        {{ clean_string('order_id') }}                          as order_id,
        {{ clean_string('customer_id') }}                       as customer_id,
        lower({{ clean_string('order_status') }})               as order_status,
        {{ to_ts('order_purchase_timestamp') }}                 as purchased_at,
        {{ to_ts('order_approved_at') }}                        as approved_at,
        {{ to_ts('order_delivered_carrier_date') }}             as delivered_to_carrier_at,
        {{ to_ts('order_delivered_customer_date') }}            as delivered_to_customer_at,
        {{ to_ts('order_estimated_delivery_date') }}            as estimated_delivery_at
    from source
)

select * from renamed
