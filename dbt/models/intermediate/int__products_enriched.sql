WITH products AS (
    SELECT * FROM {{ ref('stg__products') }}
),

translation AS (
    SELECT * FROM {{ ref('stg__product_category_name_translation') }}
),

final AS (
    SELECT
        p.product_id,
        p.category_name AS category_name_pt,
        p.name_length,
        p.description_length,
        p.photos_qty,
        p.weight_g,
        p.length_cm,
        p.height_cm,
        p.width_cm,
        coalesce(t.category_name_english, p.category_name, 'unknown') AS category_name,
        p.length_cm * p.height_cm * p.width_cm AS volume_cm3,
        (p.category_name IS null) AS is_category_missing,
        (coalesce(p.weight_g, 0) = 0) AS is_weight_suspicious
    FROM products AS p
    LEFT JOIN translation AS t
        ON p.category_name = t.category_name
)

SELECT * FROM final
