with film_actor as (

    select * from {{ ref('stg_film_actor') }}

),

films as (

    select * from {{ ref('stg_film') }}

),

actors as (

    select * from {{ ref('stg_actor') }}

)

select
    film_actor.film_id,
    film_actor.actor_id,

    films.film_title,
    films.mpaa_rating,

    actors.actor_full_name

from film_actor

inner join films
    on films.film_id = film_actor.film_id

inner join actors
    on actors.actor_id = film_actor.actor_id
