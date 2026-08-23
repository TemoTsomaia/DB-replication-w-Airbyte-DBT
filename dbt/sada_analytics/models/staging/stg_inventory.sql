with source as (

    select * from {{ source('pagila', 'inventory') }}

)

select
    inventory_id,
    film_id,
    store_id,

    last_update as source_last_update

from source
