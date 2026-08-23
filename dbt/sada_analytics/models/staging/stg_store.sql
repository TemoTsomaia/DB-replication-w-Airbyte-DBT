with source as (

    select * from {{ source('sakila', 'store') }}

)

select
    store_id,

    manager_staff_id,
    address_id,

    last_update as source_last_update

from source
