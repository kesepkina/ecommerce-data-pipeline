{{ config(severity='warn') }}

SELECT order_id
FROM {{ ref('stg__orders') }}
WHERE
    approved_at < purchased_at
    OR delivered_to_customer_at < delivered_to_carrier_at
