-- dim_film carries category_name as a plain attribute, which is only valid
-- because every film has exactly one category. Verified across all 1,000 films.
--
-- If a film ever gained a second category, dim_film would fan out to more than
-- 1,000 rows and every category rollup in the analytics layer would double
-- count. That would need a proper film-category bridge; this test is the
-- trigger for building one.

select
    film_id,
    count(*) as category_count

from {{ ref('stg_film_category') }}

group by film_id
having count(*) > 1
