with source as (

    select * from {{ source('pagila', 'language') }}

)

select
    language_id,

    trim(name)  as language_name,

    last_update as source_last_update

from source
