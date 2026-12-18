select 1
from (
    select
        (select count(*) from {{ ref('stg__orders') }})        as stg_cnt,
        (select count(*) from {{ ref('int__orders_enriched') }})      as int_cnt
) t
where stg_cnt <> int_cnt
