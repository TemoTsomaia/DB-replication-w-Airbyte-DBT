from airflow.sdk import dag, task
from airflow.providers.airbyte.operators.airbyte import AirbyteTriggerSyncOperator
from airflow.providers.snowflake.hooks.snowflake import SnowflakeHook
from airflow.providers.standard.operators.trigger_dagrun import TriggerDagRunOperator
from datetime import timedelta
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
    verifies the result using Airflow's own development role, and then hands
    off to dbt_transform_pipeline to build the models on top of it.
    """

    airbyte_retry_args = {
        'retries': 3,
        'retry_delay': timedelta(minutes=1),
    }

    sync_pagila = AirbyteTriggerSyncOperator(
        task_id='sync_pagila_to_snowflake',
        airbyte_conn_id='Airbyte_SADA_Conn',
        connection_id='7a7b57a2-b1df-42e6-ab33-665dfe240992',
        asynchronous=False,
        **airbyte_retry_args,
    )

    sync_sakila = AirbyteTriggerSyncOperator(
        task_id='sync_sakila_to_snowflake',
        airbyte_conn_id='Airbyte_SADA_Conn',
        connection_id='25712842-0cdd-4ddd-a5b4-cf17dc189cba',
        asynchronous=False,
        **airbyte_retry_args,
    )

    @task
    def verify_replication():
        """
        Confirms Airflow reaches Snowflake as its least-privilege development
        role, then reports what the syncs actually landed in each raw schema.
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

    # Kept as a separate DAG rather than more tasks here, so the transform layer
    # can be re-run on its own without re-syncing Airbyte. wait_for_completion
    # means this DAG still reports one end-to-end pass/fail.
    trigger_dbt = TriggerDagRunOperator(
        task_id='trigger_dbt_transform',
        trigger_dag_id='dbt_transform_pipeline',
        wait_for_completion=True,
        poke_interval=30,
    )

    sync_pagila >> sync_sakila >> verify_replication() >> trigger_dbt


airbyte_elt_sync_pipeline()
