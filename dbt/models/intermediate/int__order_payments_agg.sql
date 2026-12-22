WITH payments AS (
    SELECT * FROM {{ ref('stg__order_payments') }}
),

main_type AS (
    SELECT
        order_id,
        payment_type AS main_payment_type,
        row_number() OVER (
            PARTITION BY order_id
            ORDER BY payment_value DESC, payment_sequential ASC
        ) AS rn
    FROM payments
),

agg AS (
    SELECT
        order_id,
        count(*) AS payments_count,
        sum(payment_value) AS payment_amount,
        max(payment_installments) AS max_installments,
        bool_or(payment_type = 'voucher') AS has_voucher
    FROM payments
    GROUP BY order_id
),

final AS (
    SELECT
        agg.*,
        main_type.main_payment_type
    FROM agg
    LEFT JOIN main_type
        ON
            agg.order_id = main_type.order_id
            AND main_type.rn = 1
)

SELECT * FROM final
