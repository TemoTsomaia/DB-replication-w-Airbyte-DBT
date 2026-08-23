-- Encodes the source-split decision as a test.
--
-- Every dated column in this project comes from Sakila, whose events all fall
-- in 2005-2006. Pagila's equivalents are dated 2022. So a single date outside
-- the 2005-2006 window is proof that a model has started reading dates from
-- the wrong source - the exact silent failure described in sources.yml, which
-- produces plausible-looking but wrong durations and trends.
--
-- The bounds are intentionally hardcoded: they are the agreed contract for
-- which timeline this warehouse represents, not a property to be re-derived
-- from whatever the data happens to contain.

{% set timeline_start = '2005-01-01' %}
{% set timeline_end   = '2006-12-31' %}

with dated_columns as (

    select 'fact_rental.rental_date'  as source_column, rental_date  as event_date
    from {{ ref('fact_rental') }}

    union all

    select 'fact_rental.return_date', return_date
    from {{ ref('fact_rental') }}
    where return_date is not null

    union all

    select 'fact_revenue.payment_date', payment_date
    from {{ ref('fact_revenue') }}

    union all

    select 'dim_date.date_day', date_day
    from {{ ref('dim_date') }}

)

select
    source_column,
    min(event_date) as earliest_offending_date,
    max(event_date) as latest_offending_date,
    count(*)        as offending_rows

from dated_columns

where cast(event_date as date) < '{{ timeline_start }}'
   or cast(event_date as date) > '{{ timeline_end }}'

group by source_column
