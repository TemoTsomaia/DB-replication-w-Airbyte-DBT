with source as (

    select * from {{ source('sakila', 'rental') }}

)

select
    rental_id,

    inventory_id,
    customer_id,
    staff_id,

    rental_date,

    return_date,

    last_update as source_last_update

from source
