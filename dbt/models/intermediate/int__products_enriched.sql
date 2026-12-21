with products as (
    select * from {{ ref('stg__products') }}
),

translation as (
    select * from {{ ref('stg__product_category_name_translation') }}
),

final as (
    select
        p.product_id,
        p.category_name                                         as category_name_pt,
        coalesce(t.category_name_english, p.category_name, 'unknown') as category_name,
        p.name_length,
        p.description_length,
        p.photos_qty,
        p.weight_g,
        p.length_cm,
        p.height_cm,
        p.width_cm,
        p.length_cm * p.height_cm * p.width_cm                  as volume_cm3,
        (p.category_name is null)                               as is_category_missing,
        (coalesce(p.weight_g, 0) = 0)                           as is_weight_suspicious
    from products p
    left join translation t
        on p.category_name = t.category_name
)

select * from final
