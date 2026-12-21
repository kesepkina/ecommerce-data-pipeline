with sellers as (
    select * from {{ ref('stg__sellers') }}
),

geo as (
    select * from {{ ref('int__geolocation_zip') }}
),

final as (
    select
        s.seller_id,
        s.zip_code_prefix,
        s.city,
        s.state,
        g.lat,
        g.lng
    from sellers s
    left join geo g on s.zip_code_prefix = g.zip_code_prefix
)

select * from final
