-- fact_rental must be exactly one row per source rental - 16,044.
--
-- The specific risk this guards is the cross-source join. fact_rental reaches
-- Pagila's inventory and film tables to resolve film_id and store_id. If a
-- future re-sync ever landed duplicate inventory rows (Pagila's payment table
-- already demonstrated that failure mode with its partition streams), that
-- join would fan out and silently inflate every rental count in the project.
--
-- A row-count equality check catches both fan-out and rows dropped by a join
-- that should have stayed a LEFT JOIN.

with source_rentals as (

    select count(*) as row_count from {{ ref('stg_rental') }}

),

fact_rentals as (

    select count(*) as row_count from {{ ref('fact_rental') }}

)

select
    source_rentals.row_count as source_row_count,
    fact_rentals.row_count   as fact_row_count

from source_rentals
cross join fact_rentals

where source_rentals.row_count != fact_rentals.row_count
