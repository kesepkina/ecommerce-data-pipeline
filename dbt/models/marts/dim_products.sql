select
    {{ dbt_utils.generate_surrogate_key(['product_id']) }}  as product_key,
    product_id,
    category_name,
    category_name_pt,
    name_length,
    description_length,
    photos_qty,
    weight_g,
    length_cm,
    height_cm,
    width_cm,
    volume_cm3,
    is_category_missing,
    is_weight_suspicious
from {{ ref('int__products_enriched') }}
