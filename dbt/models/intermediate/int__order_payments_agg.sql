with payments as (
    select * from {{ ref('stg__order_payments') }}
),

main_type as (
    select
        order_id,
        payment_type as main_payment_type,
        row_number() over (
            partition by order_id
            order by payment_value desc, payment_sequential
        ) as rn
    from payments
),

agg as (
    select
        order_id,
        count(*)                            as payments_count,
        sum(payment_value)                  as payment_amount,
        max(payment_installments)           as max_installments,
        bool_or(payment_type = 'voucher')   as has_voucher
    from payments
    group by order_id
),

final as (
    select
        agg.*,
        main_type.main_payment_type
    from agg
    left join main_type
        on agg.order_id = main_type.order_id
       and main_type.rn = 1
)

select * from final
