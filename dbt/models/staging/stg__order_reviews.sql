with source as (
    select * from {{ source('olist', 'order_reviews') }}
),

renamed as (
    select
        {{ clean_string('review_id') }}                         as review_id,
        {{ clean_string('order_id') }}                          as order_id,
        {{ to_int('review_score') }}                            as review_score,
        {{ clean_string('review_comment_title') }}              as comment_title,
        {{ clean_string('review_comment_message') }}            as comment_message,
        {{ to_ts('review_creation_date') }}                     as created_at,
        {{ to_ts('review_answer_timestamp') }}                  as answered_at
    from source
),

keyed as (
    select
        {{ dbt_utils.generate_surrogate_key(['review_id', 'order_id']) }} as review_key,
        *
    from renamed
)

select * from keyed
