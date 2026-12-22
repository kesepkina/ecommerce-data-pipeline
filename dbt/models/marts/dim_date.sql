WITH spine AS (
    {{ dbt_utils.date_spine(
        datepart="day",
        start_date="cast('2016-01-01' as date)",
        end_date="cast('2019-01-01' as date)"
    ) }}
),

final AS (
    SELECT
        date_day::date AS date_day,
        extract(YEAR FROM date_day)::integer AS year,
        extract(QUARTER FROM date_day)::integer AS quarter,
        extract(MONTH FROM date_day)::integer AS month,
        to_char(date_day, 'YYYY-MM') AS year_month,
        extract(ISODOW FROM date_day)::integer AS day_of_week,
        to_char(date_day, 'Dy') AS day_name,
        (extract(ISODOW FROM date_day) IN (6, 7)) AS is_weekend
    FROM spine
)

SELECT * FROM final
