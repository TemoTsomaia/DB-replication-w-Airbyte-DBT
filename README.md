# SADA Analytics Pipeline

An ELT pipeline that replicates two sample OLTP databases — **Pagila** (Postgres) and **Sakila** (MySQL) — into **Snowflake** via **Airbyte**, orchestrated end-to-end by **Apache Airflow**.

## Architecture

```
Postgres (Pagila)  ─┐
                    ├─ Airbyte (abctl / local k8s) ─→ Snowflake SADA_DB
MySQL (Sakila)     ─┘                                 raw: PAGILA / SAKILA schemas
                                                              │ read-only
                                                              ▼
                                                      Snowflake ANALYTICS_DB
                                                      dbt: STAGING / INTERMEDIATE
                                                           / MARTS / ANALYTICS

Apache Airflow (docker compose)
  ├─ initialize_source_databases  → populates Pagila & Sakila schemas + data
  ├─ airbyte_elt_sync_pipeline    → triggers the two Airbyte connections,
  │                                  verifies the result from Snowflake, then
  │                                  triggers ↓
  └─ dbt_transform_pipeline       → dbt debug → source freshness → build → docs,
                                     then verifies the marts from Snowflake
```

Pagila and Sakila are **not** used interchangeably: Pagila supplies the film
catalogue and Sakila the transactions. They are dated 16 years apart, so mixing
them silently corrupts every time-based metric. See
`dbt/sada_analytics/README.md` for that decision and the two others the spec
left open.

## Stack

| Component | Where it runs |
|---|---|
| Apache Airflow 3.1.8 | `docker-compose.yml` (custom image, see `Dockerfile`) |
| Postgres (Pagila source) | `docker-compose.yml` → `postgres-pagila` |
| MySQL (Sakila source) | `docker-compose.yml` → `mysql-sakila` |
| Postgres (Airflow metadata) | `docker-compose.yml` → `postgres-airflow` |
| Airbyte | Installed locally via `abctl` (local Kubernetes via `kind`) |
| dbt (dbt-snowflake 1.12.0) | Its own virtualenv at `/opt/dbt_venv` inside the Airflow image, kept separate from Airflow's dependencies |
| Snowflake | Cloud — `SADA_DB` (raw) and `ANALYTICS_DB` (transformed) |

## Snowflake access model

Two separate identities, each created by its own script under `snowflake/`. Neither is an admin role.

| Role | Created by | Used by | Privileges |
|---|---|---|---|
| `AIRBYTE_ROLE` | `airbyte_conn_config.sql` | Airbyte's Snowflake destination | Owns `SADA_DB`, where raw data lands in per-source schemas (`PAGILA`, `SAKILA`) |
| `AIRFLOW_ROLE` | `airflow_role_config.sql` | Airflow, and dbt via Airflow | Read-only on `SADA_DB`; owns `ANALYTICS_DB`, the dbt build target |

Airflow can therefore read everything Airbyte lands and build models on top of it, but cannot modify or drop raw data. Both users authenticate with RSA key pairs rather than passwords.

## Repo layout

- `dags/` — Airflow DAGs (`db_setup_dag.py`, `airbyte_sync_dag.py`, `dbt_transform_dag.py`)
- `init_scripts/postgres/`, `init_scripts/mysql/` — schema + data SQL run by the DB setup DAG
- `snowflake/` — one-time setup scripts, both run manually as `ACCOUNTADMIN`: `airbyte_conn_config.sql` (Airbyte's destination identity) and `airflow_role_config.sql` (Airflow's development role)
- `dbt/profiles.yml` — Snowflake profile; holds no secrets, reads `DBT_*` env vars that the DAG derives from the `snowflake_dev` Airflow connection
- `dbt/sada_analytics/` — the dbt project (31 models across four layers). Its README documents the modelling decisions
- `Dockerfile`, `requirements.txt`, `dbt-requirements.txt` — custom Airflow image. Airflow providers go in the main environment, dbt into an isolated virtualenv at `/opt/dbt_venv`, because the two pin conflicting transitive dependencies — see *Why dbt has its own virtualenv* below
- `.env.example` — template for the local `.env` holding the Snowflake account, Fernet key, and Airbyte API credentials

## Running locally

1. **Generate the Snowflake key pair** for Airflow's service user:
   ```
   mkdir -p secrets
   openssl genrsa 2048 | openssl pkcs8 -topk8 -inform PEM -out secrets/airflow_snowflake_key.p8 -nocrypt
   openssl rsa -in secrets/airflow_snowflake_key.p8 -pubout -out secrets/airflow_snowflake_key.pub
   ```
   `secrets/` is gitignored and bind-mounted read-only into the Airflow containers.

2. **Create `.env`** by copying `.env.example` and filling in every value. The Fernet key can be generated with:
   ```
   python -c "from cryptography.fernet import Fernet; print(Fernet.generate_key().decode())"
   ```

3. **Run the Snowflake setup scripts** once each, as `ACCOUNTADMIN`, pasting the matching public key body into each `RSA_PUBLIC_KEY`:
   - `snowflake/airbyte_conn_config.sql` — Airbyte's destination identity and `SADA_DB`
   - `snowflake/airflow_role_config.sql` — Airflow's development role and `ANALYTICS_DB`

4. **Start the stack:**
   ```
   docker compose up -d --build
   ```
   `postgres-airflow` must report healthy and `airflow-init` must exit successfully before the other Airflow services start — this ordering is enforced via healthchecks in `docker-compose.yml`.

5. **Open the Airflow UI** at `http://localhost:8080`. Auth is set to `AIRFLOW__CORE__SIMPLE_AUTH_MANAGER_ALL_ADMINS=True`, so no login is required for local dev. All connections are defined as environment variables in `docker-compose.yml`, so none need to be created by hand.

6. **Airbyte** runs locally via `abctl`, with two connections configured in its own UI:
   - Pagila source (Postgres) → Snowflake destination (`connection_id: 7a7b57a2-b1df-42e6-ab33-665dfe240992`)
   - Sakila source (MySQL) → Snowflake destination (`connection_id: 25712842-0cdd-4ddd-a5b4-cf17dc189cba`)

7. **Trigger the DAGs in order**, from the Airflow UI:
   1. `initialize_source_databases` — populates Pagila and Sakila
   2. `airbyte_elt_sync_pipeline` — triggers both Airbyte syncs, verifies from Snowflake that the data landed and that Airflow connected under its non-admin development role, then triggers `dbt_transform_pipeline` and waits for it

   `dbt_transform_pipeline` can also be triggered on its own to rebuild the
   models without re-syncing Airbyte.

   **`initialize_source_databases` needs a fresh container to re-run.** Pagila's
   schema script has no `IF NOT EXISTS` guards, so running it against an
   already-populated database fails. `docker compose down` then `up` first — the
   source DBs have no persistent volumes, so that always yields a clean slate.

## Replication strategy

All 31 streams across both Airbyte connections are **`Full Refresh | Overwrite`**.
Nothing in the task requirements specifies a sync mode; this was a deliberate
choice, because the sources are a static fixture (incremental's steady state is
"0 rows loaded, forever"), a full re-read of ~95k rows takes seconds, and the
volume-less source DBs reset Postgres's `xmin` on every rebuild — which left
Airbyte's incremental cursor ahead of every row, making new data *invisible*
rather than merely skipped. Full refresh is idempotent and immune to that.

Syncs are **never triggered by hand**. Both connections are `scheduleType: manual`
specifically so Airflow owns scheduling, per `mentor_notes.MD` §2. The only thing
done in the Airbyte UI is connection configuration.

Each connection replicates only its source's base tables — 15 Pagila, 16 Sakila.
Reporting views are deselected on both, and Pagila's `payment_p2022_*` partitions
stay deselected (the parent `payment` table alone; including the partitions
double-counts revenue).

## dbt

The transformation layer builds `ANALYTICS_DB` from the raw replicas in four
layers — `STAGING` and `INTERMEDIATE` as views, `MARTS` and `ANALYTICS` as tables
— driven by `dbt_transform_pipeline`.

**→ [`dbt/sada_analytics/README.md`](dbt/sada_analytics/README.md)** is the
reference for that layer: the model inventory, the three modelling decisions the
spec left open (the Pagila/Sakila source split, two fact tables rather than one,
and the `Children` genre definition), how the seven `ANALYTICS` models map to the
original Stage 1 queries, and the test suite. The fourth open decision — the
replication sync mode — is under *Replication strategy* above, since it is an
Airbyte concern rather than a dbt one.

Counts, thresholds and per-model detail live there rather than being repeated
here, so there is one place to update when they change.

### Why dbt has its own virtualenv

dbt-core and Airflow pin conflicting transitive dependencies, so the image keeps
two dependency sets rather than one:

| File | Installed into | Holds |
|---|---|---|
| `requirements.txt` | Airflow's own environment | Airflow providers only |
| `dbt-requirements.txt` | a virtualenv at `/opt/dbt_venv` | `dbt-snowflake==1.12.0` |

Two consequences: dbt is invoked by absolute path (`/opt/dbt_venv/bin/dbt`) from
`BashOperator` and never imported as a library; and adding a dbt package means
editing `dbt-requirements.txt` *and* rebuilding the image.

### dbt docs

`dbt_docs_generate` runs after `dbt_build` and writes to
`dbt/sada_analytics/target/`: `manifest.json` (the project graph), `catalog.json`
(columns, types and row counts read back from Snowflake), and an `index.html`
site with per-model documentation and an interactive lineage graph.

**To read them, open `dbt/sada_analytics/target/static_index.html`** — the task
runs with `--static`, which bundles the whole site into that one self-contained
file. The plain `index.html` fetches the JSON at runtime and stays blank over
`file://`; serve the directory (`python -m http.server`) if you need it.

`target/` is gitignored and regenerated on every run, so it is safe to delete —
and absent until `dbt_transform_pipeline` has run at least once.
