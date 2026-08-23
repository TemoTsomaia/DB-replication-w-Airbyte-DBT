-- Documents, and enforces, the 1:1 rental-to-payment relationship that the
-- fact-table decision was argued over.
--
-- Verified true today: all 16,044 linked rentals have exactly one payment. That
-- near-1:1 shape is the reason fact_rental and fact_revenue look similar, and
-- the reason merging them was even a candidate. If a rental ever acquires a
-- second payment - a part payment, a late fee, a partial refund - the two facts
-- stop being interchangeable and any code that assumed otherwise is wrong. This
-- test is how we find out then rather than later.

select
    rental_id,
    count(*) as payment_count

from {{ ref('fact_revenue') }}

where rental_id is not null

group by rental_id
having count(*) > 1
