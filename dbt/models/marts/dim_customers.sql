WITH customers AS (
    SELECT * FROM {{ ref('int__customers_unique') }}
),

geo AS (
    SELECT
        zip_code_prefix,
        lat,
        lng
    FROM {{ ref('int__geolocation_zip') }}
),

final AS (
    SELECT
        {{ dbt_utils.generate_surrogate_key(['c.customer_unique_id']) }} AS customer_key,
        c.customer_unique_id,
        c.zip_code_prefix,
        c.city,
        c.state,
        g.lat::double precision AS lat,
        g.lng::double precision AS lng,
        c.orders_count::integer AS orders_count,
        c.first_order_at,
        c.last_order_at,
        c.is_repeat_customer
    FROM customers AS c
    LEFT JOIN geo AS g ON c.zip_code_prefix = g.zip_code_prefix
)

SELECT * FROM final
