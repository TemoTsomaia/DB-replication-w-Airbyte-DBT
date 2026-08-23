with source as (

    select * from {{ source('sakila', 'address') }}

)

select
    address_id,

    city_id,

    address     as address_line_1,
    address2    as address_line_2,
    district,
    postal_code,
    phone,

    last_update as source_last_update

from source
