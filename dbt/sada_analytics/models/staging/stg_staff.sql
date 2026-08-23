with source as (

    select * from {{ source('sakila', 'staff') }}

)

select
    staff_id,

    store_id,
    address_id,

    initcap(first_name)                              as staff_first_name,
    initcap(last_name)                               as staff_last_name,
    initcap(first_name) || ' ' || initcap(last_name) as staff_full_name,

    lower(email)                                     as email,
    username,
    active                                           as is_active,

    last_update                                      as source_last_update

from source
