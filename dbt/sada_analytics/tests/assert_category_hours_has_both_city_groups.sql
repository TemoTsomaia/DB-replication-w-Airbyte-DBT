-- Stage 1 query 7 asks two questions in one query - cities starting with 'a',
-- and cities containing '-' - so an answer is only complete if both groups are
-- present.
--
-- The failure this catches is a silent one: if either filter matched no cities,
-- that group would simply be absent from the output and the model would still
-- look like a valid result set. Asserting both labels appear exactly once turns
-- that into a build failure. (Exactly once also means a tie for the top
-- category, which RANK() would legitimately return as two rows, gets flagged for
-- a human to look at rather than passing unnoticed.)

with expected_groups as (

    select 'Cities starting with "a"' as city_group
    union all
    select 'Cities containing "-"'

),

actual_groups as (

    select
        city_group,
        count(*) as row_count

    from {{ ref('category_rental_hours_analysis') }}
    group by city_group

)

select
    expected_groups.city_group,
    coalesce(actual_groups.row_count, 0) as row_count

from expected_groups

left join actual_groups
    on actual_groups.city_group = expected_groups.city_group

where coalesce(actual_groups.row_count, 0) != 1
