with films as (

    select * from {{ ref('dim_film') }}

),

catalogue_total as (

    select count(*) as total_films from films

)

select
    films.category_id,
    films.category_name,

    count(*)                                                     as film_count,

    round(100.0 * count(*) / (select total_films from catalogue_total), 2)
                                                                 as pct_of_catalogue,

    rank() over (order by count(*) desc)                          as category_rank

from films

group by
    films.category_id,
    films.category_name

order by film_count desc
