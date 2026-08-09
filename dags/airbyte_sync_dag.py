from airflow.sdk import dag, task
from airflow.providers.airbyte.operators.airbyte import AirbyteTriggerSyncOperator
from airflow.providers.snowflake.hooks.snowflake import SnowflakeHook
import pendulum

ADMIN_ROLES = {'ACCOUNTADMIN', 'SECURITYADMIN', 'SYSADMIN', 'ORGADMIN'}


@dag(
    dag_id='airbyte_elt_sync_pipeline',
    start_date=pendulum.datetime(2026, 1, 1, tz="UTC"),
    schedule=None,
    catchup=False,
    tags=['ELT', 'Airbyte', 'Snowflake']
)
def airbyte_elt_sync_pipeline():
    """
    This DAG triggers the Airbyte connections to sync data
    from local Postgres (Pagila) and MySQL (Sakila) to Snowflake,
    then verifies the result using Airflow's own development role.
    """

    sync_pagila = AirbyteTriggerSyncOperator(
        task_id='sync_pagila_to_snowflake',
        airbyte_conn_id='Airbyte_SADA_Conn',
        connection_id='7a7b57a2-b1df-42e6-ab33-665dfe240992',
        asynchronous=False,
    )

    sync_sakila = AirbyteTriggerSyncOperator(
        task_id='sync_sakila_to_snowflake',
        airbyte_conn_id='Airbyte_SADA_Conn',
        connection_id='25712842-0cdd-4ddd-a5b4-cf17dc189cba',
        asynchronous=False,
    )

    @task
    def verify_replication():
        """
        Confirms Airflow reaches Snowflake as its least-privilege development
        role, then reports what the syncs actually landed in each raw schema.

        Uses SnowflakeHook rather than SnowflakeOperator, per the project
        constraint on raw SQL executed outside dbt.
        """
        hook = SnowflakeHook(snowflake_conn_id='snowflake_dev')

        user, role, warehouse = hook.get_first(
            "SELECT CURRENT_USER(), CURRENT_ROLE(), CURRENT_WAREHOUSE()"
        )
        print(f"Connected to Snowflake as user={user}, role={role}, warehouse={warehouse}")

        if role.upper() in ADMIN_ROLES:
            raise ValueError(
                f"Airflow must operate under a development role, but connected as '{role}'."
            )

        schema_counts = hook.get_records(
            """
            SELECT table_schema,
                   COUNT(*) AS table_count,
                   COALESCE(SUM(row_count), 0) AS total_rows
            FROM SADA_DB.INFORMATION_SCHEMA.TABLES
            WHERE table_type = 'BASE TABLE'
            GROUP BY table_schema
            ORDER BY table_schema
            """
        )

        if not schema_counts:
            raise ValueError(
                "No tables visible in SADA_DB - either replication landed nothing"
                "or the development role is missing SELECT grants."
            )

        for schema, table_count, total_rows in schema_counts:
            print(f"{schema}: {table_count} tables, {total_rows} rows")

    sync_pagila >> sync_sakila >> verify_replication()


airbyte_elt_sync_pipeline()
