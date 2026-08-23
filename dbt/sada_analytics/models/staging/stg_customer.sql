with source as (

    select * from {{ source('sakila', 'customer') }}

)

select
    customer_id,

    store_id,
    address_id,

    initcap(first_name)                              as customer_first_name,
    initcap(last_name)                               as customer_last_name,
    initcap(first_name) || ' ' || initcap(last_name) as customer_full_name,

    lower(email)                                     as email,

    active                                           as is_active,

    create_date                                      as customer_created_at,
    last_update                                      as source_last_update

from source
