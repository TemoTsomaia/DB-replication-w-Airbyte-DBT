# Pagila Analytics Project

An ELT pipeline that replicates two sample OLTP databases — **Pagila** (Postgres) and **Sakila** (MySQL) — into **Snowflake** via **Airbyte**, orchestrated end-to-end by **Apache Airflow**.

## Architecture

```
Postgres (Pagila)  ─┐
                    ├─ Airbyte (abctl / local k8s) ─→ Snowflake SADA_DB
MySQL (Sakila)     ─┘                                 raw: PAGILA / SAKILA schemas
                                                              │ read-only
                                                              ▼
                                                      Snowflake ANALYTICS_DB
                                                      dbt build target

Apache Airflow (docker compose)
  ├─ initialize_source_databases  → populates Pagila & Sakila schemas + data
  └─ airbyte_elt_sync_pipeline    → triggers the two Airbyte connections, then
                                     verifies the result from Snowflake
```

## Stack

| Component | Where it runs |
|---|---|
| Apache Airflow 3.1.8 | `docker-compose.yml` (custom image, see `Dockerfile`) |
| Postgres (Pagila source) | `docker-compose.yml` → `postgres-pagila` |
| MySQL (Sakila source) | `docker-compose.yml` → `mysql-sakila` |
| Postgres (Airflow metadata) | `docker-compose.yml` → `postgres-airflow` |
| Airbyte | Installed locally via `abctl` (local Kubernetes via `kind`) |
| Snowflake | Cloud — `SADA_DB` (raw) and `ANALYTICS_DB` (transformed) |

## Snowflake access model

Two separate identities, each created by its own script under `snowflake/`. Neither is an admin role.

| Role | Created by | Used by | Privileges |
|---|---|---|---|
| `AIRBYTE_ROLE` | `airbyte_conn_config.sql` | Airbyte's Snowflake destination | Owns `SADA_DB`, where raw data lands in per-source schemas (`PAGILA`, `SAKILA`) |
| `AIRFLOW_ROLE` | `airflow_role_config.sql` | Airflow, and dbt via Airflow | Read-only on `SADA_DB`; owns `ANALYTICS_DB`, the dbt build target |

Airflow can therefore read everything Airbyte lands and build models on top of it, but cannot modify or drop raw data. Both users authenticate with RSA key pairs rather than passwords.

## Repo layout

- `dags/` — Airflow DAGs (`db_setup_dag.py`, `airbyte_sync_dag.py`)
- `init_scripts/postgres/`, `init_scripts/mysql/` — schema + data SQL run by the DB setup DAG
- `snowflake/` — one-time setup scripts, both run manually as `ACCOUNTADMIN`: `airbyte_conn_config.sql` (Airbyte's destination identity) and `airflow_role_config.sql` (Airflow's development role)
- `Dockerfile`, `requirements.txt` — custom Airflow image with the Airbyte and Snowflake providers installed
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
   2. `airbyte_elt_sync_pipeline` — triggers both Airbyte syncs, then verifies from Snowflake that the data landed and that Airflow connected under its non-admin development role
