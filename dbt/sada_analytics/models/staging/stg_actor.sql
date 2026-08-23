with source as (

    select * from {{ source('pagila', 'actor') }}

)

select
    actor_id,

    initcap(first_name)                                as actor_first_name,
    initcap(last_name)                                 as actor_last_name,
    initcap(first_name) || ' ' || initcap(last_name)   as actor_full_name,

    last_update                                        as source_last_update

from source
