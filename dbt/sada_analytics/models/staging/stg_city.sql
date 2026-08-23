with source as (

    select * from {{ source('sakila', 'city') }}

)

select
    city_id,
    country_id,

    city        as city_name,

    last_update as source_last_update

from source
