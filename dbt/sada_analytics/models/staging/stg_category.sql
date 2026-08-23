with source as (

    select * from {{ source('pagila', 'category') }}

)

select
    category_id,

    name        as category_name,

    last_update as source_last_update

from source
