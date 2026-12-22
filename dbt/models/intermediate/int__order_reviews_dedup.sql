WITH ranked AS (
    SELECT
        *,
        row_number() OVER (
            PARTITION BY order_id
            ORDER BY answered_at DESC NULLS LAST, created_at DESC NULLS LAST, review_key ASC
        ) AS rn
    FROM {{ ref('stg__order_reviews') }}
),

final AS (
    SELECT
        review_key,
        review_id,
        order_id,
        review_score,
        comment_title,
        comment_message,
        created_at,
        answered_at,
        (comment_message IS NOT null) AS has_comment
    FROM ranked
    WHERE rn = 1
)

SELECT * FROM final
