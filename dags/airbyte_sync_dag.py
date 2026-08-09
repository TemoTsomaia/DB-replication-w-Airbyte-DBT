from airflow.decorators import dag
from airflow.providers.airbyte.operators.airbyte import AirbyteTriggerSyncOperator
import pendulum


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
    from local Postgres (Pagila) and MySQL (Sakila) to Snowflake.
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

    sync_pagila >> sync_sakila


airbyte_elt_sync_pipeline()