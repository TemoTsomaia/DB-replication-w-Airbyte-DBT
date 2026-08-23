with rentals as (

    select * from {{ ref('fact_rental') }}

),

bridge as (

    select * from {{ ref('int_film_actor_bridge') }}

),

actors as (

    select * from {{ ref('dim_actor') }}

),

rentals_per_actor as (

    select
        bridge.actor_id,

        count(*)                            as rental_count,
        count(distinct rentals.film_id)     as rented_film_count,
        count(distinct rentals.customer_id) as distinct_customer_count

    from rentals

    inner join bridge
        on bridge.film_id = rentals.film_id

    group by bridge.actor_id

)

select
    actors.actor_id,
    actors.actor_full_name,

    actors.film_count                        as catalogue_film_count,

    rentals_per_actor.rental_count,
    rentals_per_actor.rented_film_count,
    rentals_per_actor.distinct_customer_count,

    rank() over (order by rentals_per_actor.rental_count desc)
                                             as rental_rank

from actors

inner join rentals_per_actor
    on rentals_per_actor.actor_id = actors.actor_id

qualify row_number() over (
            order by rentals_per_actor.rental_count desc, actors.actor_id
        ) <= 10

order by rental_count desc
