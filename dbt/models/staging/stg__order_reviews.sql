WITH source AS (
    SELECT * FROM {{ source('olist', 'order_reviews') }}
),

renamed AS (
    SELECT
        {{ clean_string('review_id') }} AS review_id,
        {{ clean_string('order_id') }} AS order_id,
        {{ to_int('review_score') }} AS review_score,
        {{ clean_string('review_comment_title') }} AS comment_title,
        {{ clean_string('review_comment_message') }} AS comment_message,
        {{ to_ts('review_creation_date') }} AS created_at,
        {{ to_ts('review_answer_timestamp') }} AS answered_at
    FROM source
),

keyed AS (
    SELECT
        {{ dbt_utils.generate_surrogate_key(['review_id', 'order_id']) }} AS review_key,
        *
    FROM renamed
)

SELECT * FROM keyed
