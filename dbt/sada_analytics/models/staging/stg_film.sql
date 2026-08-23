with source as (

    select * from {{ source('pagila', 'film') }}

)

select
    film_id,

    title                                   as film_title,
    description                             as film_description,

    cast(release_year as number(4, 0))      as release_year,

    language_id,
    original_language_id,

    rental_duration                         as rental_duration_days,

    cast(rental_rate as number(10, 2))      as rental_rate,
    cast(replacement_cost as number(10, 2)) as replacement_cost,

    rating                                  as mpaa_rating,
    length                                  as film_length_minutes,
    special_features,

    last_update                             as source_last_update

from source
