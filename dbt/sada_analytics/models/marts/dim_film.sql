with films as (

    select * from {{ ref('stg_film') }}

),

film_category as (

    select * from {{ ref('stg_film_category') }}

),

categories as (

    select * from {{ ref('stg_category') }}

),

languages as (

    select * from {{ ref('stg_language') }}

),

inventory_by_film as (

    select
        film_id,
        count(*)                  as inventory_copies,
        count(distinct store_id)  as stores_stocking

    from {{ ref('stg_inventory') }}
    group by film_id

)

select
    films.film_id,

    films.film_title,
    films.film_description,
    films.release_year,

    categories.category_id,
    categories.category_name,

    languages.language_id,
    languages.language_name,

    films.mpaa_rating,
    films.film_length_minutes,
    films.rental_duration_days,
    films.rental_rate,
    films.replacement_cost,
    films.special_features,

    coalesce(inventory_by_film.inventory_copies, 0) as inventory_copies,
    coalesce(inventory_by_film.stores_stocking, 0)  as stores_stocking,

    -- 42 of the 1,000 films are in the catalogue but held by no store.
    coalesce(inventory_by_film.inventory_copies, 0) > 0
        as is_in_inventory,

    -- Agreed project definition of a children's film: the Children genre.
    categories.category_name = 'Children'
        as is_children_film

from films

left join film_category
    on film_category.film_id = films.film_id

left join categories
    on categories.category_id = film_category.category_id

left join languages
    on languages.language_id = films.language_id

left join inventory_by_film
    on inventory_by_film.film_id = films.film_id
