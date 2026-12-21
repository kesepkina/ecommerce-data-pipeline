with spine as (
    {{ dbt_utils.date_spine(
        datepart="day",
        start_date="cast('2016-01-01' as date)",
        end_date="cast('2019-01-01' as date)"
    ) }}
),

final as (
    select
        date_day::date                                  as date_day,
        extract(year from date_day)::integer            as year,
        extract(quarter from date_day)::integer         as quarter,
        extract(month from date_day)::integer           as month,
        to_char(date_day, 'YYYY-MM')                    as year_month,
        extract(isodow from date_day)::integer          as day_of_week,
        to_char(date_day, 'Dy')                         as day_name,
        (extract(isodow from date_day) in (6, 7))       as is_weekend
    from spine
)

select * from final
