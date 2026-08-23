with films as (

    select * from {{ ref('dim_film') }}

),

inventory as (

    select * from {{ ref('stg_inventory') }}

)

select
    films.film_id,
    films.film_title,

    films.category_name,
    films.language_name,
    films.mpaa_rating,
    films.release_year,
    films.film_length_minutes,
    films.rental_rate,
    films.replacement_cost

from films

left join inventory
    on inventory.film_id = films.film_id

-- The anti-join: only films for which no inventory row matched.
where inventory.film_id is null

order by films.film_title
