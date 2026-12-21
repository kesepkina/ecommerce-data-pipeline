with ranked as (
    select
        *,
        row_number() over (
            partition by order_id
            order by answered_at desc nulls last, created_at desc nulls last, review_key
        ) as rn
    from {{ ref('stg__order_reviews') }}
),

final as (
    select
        review_key,
        review_id,
        order_id,
        review_score,
        comment_title,
        comment_message,
        (comment_message is not null)   as has_comment,
        created_at,
        answered_at
    from ranked
    where rn = 1
)

select * from final
