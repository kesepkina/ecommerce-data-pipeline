with source as (
    select * from {{ source('olist', 'order_payments') }}
),

renamed as (
    select
        {{ clean_string('order_id') }}                          as order_id,
        {{ to_int('payment_sequential') }}                      as payment_sequential,
        lower({{ clean_string('payment_type') }})               as payment_type,
        {{ to_int('payment_installments') }}                    as payment_installments,
        {{ to_numeric('payment_value') }}                       as payment_value
    from source
),

keyed as (
    select
        {{ dbt_utils.generate_surrogate_key(['order_id', 'payment_sequential']) }} as order_payment_key,
        *
    from renamed
)

select * from keyed
