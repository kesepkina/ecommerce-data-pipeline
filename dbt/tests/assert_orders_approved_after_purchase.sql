{{ config(severity='warn') }}

select order_id
from {{ ref('stg__orders') }}
where approved_at < purchased_at
   or delivered_to_customer_at < delivered_to_carrier_at
