with source as (

    select * from {{ source('sakila', 'country') }}

)

select
    country_id,

    country     as country_name,

    last_update as source_last_update

from source
