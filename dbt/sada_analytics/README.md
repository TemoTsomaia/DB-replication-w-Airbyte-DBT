# sada_analytics

dbt project transforming the raw Airbyte replicas in `SADA_DB` into a
dimensional model in `ANALYTICS_DB`. Run by Airflow's `dbt_transform_pipeline`
DAG; see the repo root README for how to run it.

## Layers

| Layer | Schema | Materialisation | Models | Purpose |
|---|---|---|---|---|
| staging | `ANALYTICS_DB.STAGING` | view | 15 | One per raw table. Rename, recast, drop Airbyte metadata. No joins. |
| intermediate | `ANALYTICS_DB.INTERMEDIATE` | view | 3 | Joins and business logic. Not consumed directly by reports. |
| marts | `ANALYTICS_DB.MARTS` | table | 6 | The dimensional model. The stable public interface. |
| analytics | `ANALYTICS_DB.ANALYTICS` | table | 7 | The reporting questions. Reads only from marts. |

Staging and intermediate are views so they cost nothing to store and always
reflect the latest raw load. Marts and analytics are tables so BI queries hit
materialised results instead of re-running the whole join graph.

Schemas are plain (`STAGING`, not `ANALYTICS_STAGING`) via the
`generate_schema_name` macro override — see the caveat documented in that file.

## Requirements decisions

Three questions in the spec were ambiguous. Each was resolved, and the reasoning
lives next to the code it governs rather than only here.

### 1. Which source feeds which model

All nine required staging models exist as tables in *both* raw schemas, so the
model names alone don't identify a source. The datasets are 16 years apart with
zero overlap:

| | Rental dates | Payment dates |
|---|---|---|
| Pagila | 2022-02-14 → 2022-08-23 | 2022-01-23 → 2022-07-27 |
| Sakila | 2005-05-24 → 2006-02-14 | 2005-05-24 → 2006-02-14 |

They share an ID space, so a cross-source join **succeeds silently** and would
attach 2022 payments to 2005 rentals — wrong numbers that look plausible.

**Decision:** every join between two *dated* tables stays inside one source.

- **Pagila** → the film catalogue (`film`, `actor`, `category`, `film_actor`,
  `film_category`, `language`, `inventory`) — all undated reference data.
- **Sakila** → transactions and the parties to them (`rental`, `payment`,
  `customer`, `address`, `city`, `country`, `staff`, `store`) — every dated
  table in the project.

Verified before committing: 0 Sakila rentals fail to resolve against Pagila's
inventory, and the catalogue tables are identical across both databases.

→ Documented in `models/staging/sources.yml`. Enforced by
`tests/assert_no_cross_source_date_leakage.sql`.

### 2. `fact_rental` vs `fact_revenue` — kept separate

Rentals (16,044) and payments (16,049) are near-1:1 — exactly one payment per
linked rental — which is what made merging them into a single
`fact_rental_transactions` a real option.

**Decision:** two fact tables, one per business process.

- `fact_rental` — operations. Grain: rental. Volume, duration, lateness. No amount.
- `fact_revenue` — finance. Grain: payment. Amount, nullable `rental_id`.

Reasoning: the 1:1 is a property of this snapshot, not a rule of the business (a
part payment or refund breaks it immediately); consolidating needs a full outer
join plus a `transaction_type` flag that every downstream query must then filter
on; and the two have different natural date grains, so sharing a row would make
"revenue in July" ambiguous.

**The 5 orphan payments** (no `rental_id`, 9.95 of 67,416.51) are retained *by
construction*: `fact_revenue` is built at payment grain with a LEFT JOIN to
rental, so no join can drop them. `store_id` resolves via `staff_id` rather than
via the rental, so all 16,049 payments still attribute to a store.
`highest_revenue_category` carries them as an explicit `Unattributed` row so its
total still reconciles to `fact_revenue` exactly.

→ Documented in `models/marts/marts.yml`. Enforced by
`assert_revenue_reconciles_to_source.sql`, `assert_orphan_payments_retained.sql`
and `assert_one_payment_per_rental.sql`.

### 3. "Top children actors" — the Children *genre*

**Decision:** a children's film is a film in the `Children` category (60 films),
not a film rated G or PG (372 films).

`Children` is a genre the business curates in its own taxonomy; an MPAA rating
is an age-suitability certificate from an external body. G/PG sweeps in action,
sci-fi and horror titles nobody would shelve as children's content — it measures
"safe for a child to watch", not "made for children". Using the genre also keeps
this model consistent with the other four category-based models in the layer.

The definition lives in exactly one place — `dim_film.is_children_film` — so
revisiting it is a one-line change.

→ Documented in `models/marts/marts.yml` and `models/analytics/analytics.yml`.

## The analytics layer — the Stage 1 queries

Each of the seven models recreates one Stage 1 query. The original wording is
quoted at the top of every `.sql` file and summarised in `analytics.yml`, because
several of them constrain the **output shape** in ways the model name doesn't
reveal.

| Model | Query | Output shape | Result |
|---|---|---|---|
| `film_category_distribution` | Movies per category, sorted desc | 16 rows | Sports 74 |
| `top_rented_actors` | The 10 actors whose movies rented most | exactly 10 rows | Gina Degeneres, 753 |
| `highest_revenue_category` | The category most money was spent on | 1 row (ties kept) | Sports, 5,314.21 |
| `films_not_in_inventory` | Movie names not in inventory, **no `IN`** | 42 rows | anti-join |
| `top_children_actors` | Top 3 actors by Children-category films, **all ties** | 19 rows | Helen Voight, 7 |
| `customer_distribution_by_city` | Active/inactive customers per city, by inactive desc | 597 rows | 584 active / 15 inactive |
| `category_rental_hours_analysis` | Top category by rental hours for `a*` cities and `*-*` cities, **one query** | 2 rows | `a*` → Sports 12,360.33; `-` → Foreign 6,472.13 |

Where the wording is ambiguous, the reading taken is stated in `analytics.yml` so
a reviewer can disagree with the interpretation rather than reverse-engineer it.
Three readings matter:

- **Q3** returns the winner via `RANK() = 1`, not `LIMIT 1`, so a tie for first
  would return both rows rather than silently picking one.
- **Q5** ranks by **number of films**, not rentals, and uses `DENSE_RANK` — "top
  3 … output all of them" means the top three distinct counts with every tied
  actor listed. `RANK` skips ranks after a tie and could drop the third group
  entirely; `ROW_NUMBER` would discard tied actors, which the query forbids.
  This query's wording also **confirms** the earlier `Children`-genre decision:
  it says *category*, not rating.
- **Q7** attributes rental hours through the **customer's** city, per the
  query's own `customer.address_id` parenthetical — not the store's — and
  `starting with "a"` qualifies the city, not the category.

Q2 asks for exactly 10 rows, so it cuts with `ROW_NUMBER` (tie broken on
`actor_id`); `rank() <= 10` could return 11+ on a boundary tie. Q5 explicitly
asks for ties, hence `DENSE_RANK`. The difference is deliberate, and both are
tested.

Caveats worth knowing before reading the numbers:

- `top_rented_actors` — a rental credits **every** actor billed in the film, so
  `rental_count` is **not additive across actors**. Summing it gives a multiple
  of the 16,044 real rentals.
- `films_not_in_inventory` — means "no inventory row exists", not "all copies
  currently rented out". Uses a LEFT JOIN anti-join to honour the no-`IN`
  constraint; `NOT IN` against a NULL-yielding subquery would return no rows at
  all.
- `category_rental_hours_analysis` — hours only exist for returned rentals. 183
  of 16,044 were still out; they count in `rental_count` but contribute no hours,
  so `returned_rental_count` is the real basis.
- `highest_revenue_category` — the 5 payments with no rental link (9.95) have no
  category and are excluded. They cannot change the winner, but the exclusion is
  deliberate: this answers "which category earned most", not "where did all
  revenue go". `fact_revenue` remains the reconciling total.

These models read from marts, with one deliberate exception:
`int_film_actor_bridge`, because Q2 and Q5 need the film-actor many-to-many and
no mart-layer object exposes it.

## Tests

212 nodes build clean (31 models, 181 tests). Alongside the generic
`unique` / `not_null` / `relationships` / `accepted_values` tests, eight singular
tests encode the decisions above:

| Test | Guards |
|---|---|
| `assert_revenue_reconciles_to_source` | No revenue lost between staging and `fact_revenue` (row count *and* total) |
| `assert_orphan_payments_retained` | The rental-less payments survive, compared against the source count rather than a hardcoded 5 |
| `assert_fact_rental_matches_source` | The cross-source inventory join hasn't fanned out or dropped rentals |
| `assert_no_cross_source_date_leakage` | No date outside 2005–2006, i.e. no model has started reading dates from Pagila |
| `assert_one_payment_per_rental` | The 1:1 assumption the two-fact design was argued over |
| `assert_film_has_single_category` | `dim_film` can keep carrying `category_name` inline |
| `assert_top_rented_actors_returns_ten_rows` | Q2's "10 actors" is part of the spec — fails if the tie-handling is loosened to `rank() <= 10` |
| `assert_category_hours_has_both_city_groups` | Q7 answers both city groups; catches a filter matching nothing, which would otherwise look like a valid result set |

Two `relationships` tests are also load-bearing rather than routine:
`stg_rental.inventory_id` and `stg_inventory.store_id` both cross sources, so
they re-verify the source-split assumption on every build.

## Source freshness

Declared on both sources over `_AIRBYTE_EXTRACTED_AT` — the only candidate field,
since every other timestamp here (`last_update`, `rental_date`, `payment_date`) is
frozen sample data from 2006/2022. Thresholds: **12h warn, 24h error**, covering
all 31 declared raw tables.

**That error gate is only valid because every Airbyte stream is
`Full Refresh | Overwrite`.** Each sync rewrites every row, so the timestamp always
advances and genuinely means "when we last replicated". A raw layer older than a
day therefore means replication has not run.

It was not always so. Under `Incremental | Append + Deduped` the field recorded
when a row last *moved*, not when we last checked, so a sync that found nothing
new left it untouched — and separately, because the source DBs have no persistent
volume, `docker compose down` recreated them and Postgres restarted `xmin` *below*
Airbyte's saved cursor, so syncs moved zero rows while reporting success. Both were
observed together: a green end-to-end sync followed by all 15 sources reporting
STALE with 11-day-old timestamps. No error threshold can distinguish "replication
is broken" from "nothing changed" under those conditions, which is why freshness
was warn-only until the streams were switched.

**If the streams ever go back to incremental, drop `error_after` again** or it will
fail healthy builds.

`dbt_source_freshness` is also non-blocking (`dbt_build` uses
`trigger_rule='all_done'`), so a freshness failure never stops a model rebuild —
iterating on model SQL against an unchanged raw layer stays possible.

## Sources

All 31 replicated tables are declared, but only 15 are consumed: both raw schemas
hold a full copy of the dataset. The other 16 are declared for requirement
coverage and freshness monitoring, each with a **DO NOT USE** description naming
the table to use instead.

This is a guardrail, not bookkeeping. `source('pagila', 'rental')` looks exactly as
reasonable as `source('sakila', 'rental')`, and picking the wrong one silently
yields ~6,000-day rental durations. Pagila's dated tables (`rental`, `payment`,
`customer`) are the dangerous ones; Sakila's catalogue copies are merely redundant,
having been verified identical to Pagila's.

## Running it outside Airflow

`profiles.yml` holds no credentials — it reads six `DBT_*` environment variables
that the DAG derives from the `snowflake_dev` Airflow connection. To run by hand,
export them first:

```
DBT_SNOWFLAKE_ACCOUNT, DBT_SNOWFLAKE_USER, DBT_SNOWFLAKE_ROLE,
DBT_SNOWFLAKE_WAREHOUSE, DBT_SNOWFLAKE_DATABASE, DBT_SNOWFLAKE_PRIVATE_KEY_PATH
```

then `dbt build --profiles-dir ..` from this directory.
