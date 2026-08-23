with children_films as (

    select film_id
    from {{ ref('dim_film') }}
    where is_children_film

),

bridge as (

    select * from {{ ref('int_film_actor_bridge') }}

),

actors as (

    select * from {{ ref('dim_actor') }}

),

children_films_per_actor as (

    select
        bridge.actor_id,

        count(*) as children_film_count

    from bridge

    inner join children_films
        on children_films.film_id = bridge.film_id

    group by bridge.actor_id

)

select
    actors.actor_id,
    actors.actor_full_name,

    children_films_per_actor.children_film_count,

    -- Total catalogue films, for context on how specialised the actor is.
    actors.film_count as catalogue_film_count,

    dense_rank() over (order by children_films_per_actor.children_film_count desc)
        as children_film_rank

from actors

-- Inner join: an actor with no Children-category films is not in scope for this
-- question, rather than being ranked last in it.
inner join children_films_per_actor
    on children_films_per_actor.actor_id = actors.actor_id

qualify dense_rank() over (
            order by children_films_per_actor.children_film_count desc
        ) <= 3

order by children_film_count desc, actor_full_name
