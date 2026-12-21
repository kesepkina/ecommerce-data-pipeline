select 1
from (
    select
        (select count(*) from {{ ref('stg_olist__order_items') }})       as stg_cnt,
        (select count(*) from {{ ref('int_order_items_enriched') }})     as int_cnt
) t
where stg_cnt <> int_cnt