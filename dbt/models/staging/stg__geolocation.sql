WITH source AS (
    SELECT * FROM {{ source('olist', 'geolocation') }}
),

renamed AS (
    SELECT
        {{ to_zip('geolocation_zip_code_prefix') }} AS zip_code_prefix,
        {{ clean_string('geolocation_lat') }}::double precision AS lat,
        {{ clean_string('geolocation_lng') }}::double precision AS lng,
        lower({{ clean_string('geolocation_city') }}) AS city,
        upper({{ clean_string('geolocation_state') }}) AS state
    FROM source
)

SELECT * FROM renamed
