with actors as (

    select * from {{ ref('stg_actor') }}

),

bridge as (

    select * from {{ ref('int_film_actor_bridge') }}

),

films as (

    select * from {{ ref('dim_film') }}

),

film_counts as (

    select
        bridge.actor_id,

        count(*)                                                as film_count,
        count_if(films.is_children_film)                        as children_film_count,
        count_if(films.is_in_inventory)                         as stocked_film_count

    from bridge
    inner join films
        on films.film_id = bridge.film_id
    group by bridge.actor_id

)

select
    actors.actor_id,

    actors.actor_first_name,
    actors.actor_last_name,
    actors.actor_full_name,

    coalesce(film_counts.film_count, 0)           as film_count,
    coalesce(film_counts.children_film_count, 0)  as children_film_count,
    coalesce(film_counts.stocked_film_count, 0)   as stocked_film_count

from actors

left join film_counts
    on film_counts.actor_id = actors.actor_id
