SELECT 1
FROM (
    SELECT
        (SELECT count(*) FROM {{ ref('stg__orders') }}) AS stg_cnt,
        (SELECT count(*) FROM {{ ref('int__orders_enriched') }}) AS int_cnt
) AS t
WHERE stg_cnt <> int_cnt
