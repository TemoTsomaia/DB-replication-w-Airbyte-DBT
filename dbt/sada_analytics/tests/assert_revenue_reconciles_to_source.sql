-- The guarantee that the two-fact design rests on: not one cent of revenue is
-- lost between staging and the finance fact table.
--
-- This is the test that answers "if you keep revenue in its own fact table,
-- how do you know you haven't dropped any?". It compares both the total amount
-- and the row count, so a dropped row shows up even if amounts happened to
-- offset. Expected today: 16,049 rows, 67,416.51.
--
-- Returns rows only on failure, which is what makes it a dbt test.

with source_totals as (

    select
        count(*)    as row_count,
        sum(amount) as total_amount

    from {{ ref('stg_payment') }}

),

fact_totals as (

    select
        count(*)    as row_count,
        sum(amount) as total_amount

    from {{ ref('fact_revenue') }}

)

select
    source_totals.row_count    as source_row_count,
    fact_totals.row_count      as fact_row_count,
    source_totals.total_amount as source_total_amount,
    fact_totals.total_amount   as fact_total_amount

from source_totals
cross join fact_totals

where source_totals.row_count   != fact_totals.row_count
   or source_totals.total_amount != fact_totals.total_amount
