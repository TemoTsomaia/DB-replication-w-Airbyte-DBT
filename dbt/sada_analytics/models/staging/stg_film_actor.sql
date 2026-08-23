with source as (

    select * from {{ source('pagila', 'film_actor') }}

)

select
    film_id,
    actor_id,

    last_update as source_last_update

from source
