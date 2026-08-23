-- Stage 1 query 2 asks for "the 10 actors whose movies rented the most", so the
-- row count is part of the specification, not an incidental property.
--
-- This is the tripwire for the tie-handling: the model cuts with ROW_NUMBER
-- precisely so a tie at the boundary cannot push the output to 11 rows. If
-- someone later "simplifies" that to `rank() <= 10`, this test fails the moment
-- the data has a tie at tenth place.

select count(*) as row_count

from {{ ref('top_rented_actors') }}

having count(*) != 10
