-- The 5 payments with no rental_id must survive into fact_revenue, flagged
-- rather than filtered.
--
-- Asserted against the source count rather than a hardcoded 5, so the test
-- tracks the data instead of freezing a number: if the source ever gains or
-- loses an orphan payment this still passes, and it only fails when the
-- pipeline itself starts dropping them. The amount is compared too, so a row
-- kept with its amount nulled out is also caught.

with source_orphans as (

    select
        count(*)    as row_count,
        coalesce(sum(amount), 0) as total_amount

    from {{ ref('stg_payment') }}
    where rental_id is null

),

fact_orphans as (

    select
        count(*)    as row_count,
        coalesce(sum(amount), 0) as total_amount

    from {{ ref('fact_revenue') }}
    where not has_linked_rental

)

select
    source_orphans.row_count    as source_orphan_count,
    fact_orphans.row_count      as fact_orphan_count,
    source_orphans.total_amount as source_orphan_amount,
    fact_orphans.total_amount   as fact_orphan_amount

from source_orphans
cross join fact_orphans

where source_orphans.row_count    != fact_orphans.row_count
   or source_orphans.total_amount != fact_orphans.total_amount
