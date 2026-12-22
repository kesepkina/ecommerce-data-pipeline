WITH sellers AS (
    SELECT * FROM {{ ref('stg__sellers') }}
),

geo AS (
    SELECT * FROM {{ ref('int__geolocation_zip') }}
),

final AS (
    SELECT
        s.seller_id,
        s.zip_code_prefix,
        s.city,
        s.state,
        g.lat,
        g.lng
    FROM sellers AS s
    LEFT JOIN geo AS g ON s.zip_code_prefix = g.zip_code_prefix
)

SELECT * FROM final
