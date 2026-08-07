from airflow.decorators import dag
from airflow.providers.common.sql.operators.sql import SQLExecuteQueryOperator
import pendulum

@dag(
    dag_id='initialize_source_databases',
    start_date=pendulum.datetime(2026, 1, 1, tz="UTC"),
    schedule=None,
    catchup=False,
    template_searchpath=['/opt/airflow/init_scripts'],
    tags=['setup', 'pagila', 'sakila']
)
def initialize_source_databases():
    """
    This DAG initializes the schemas and populates the data for
    both the Pagila and Sakila databases.
    """
    setup_pagila_schema = SQLExecuteQueryOperator(
        task_id='setup_pagila_schema',
        conn_id='postgres_pagila',
        sql='postgres/01_pagila_schema.sql',
        split_statements=True,
        autocommit=True,
    )

    setup_pagila_data = SQLExecuteQueryOperator(
        task_id='setup_pagila_data',
        conn_id='postgres_pagila',
        sql='postgres/02_pagila_data.sql',
        split_statements=True,
        autocommit=True,
    )

    setup_sakila_schema = SQLExecuteQueryOperator(
        task_id='setup_sakila_schema',
        conn_id='mysql_sakila',
        sql='mysql/01_sakila_schema.sql',
        split_statements=True,
        autocommit=True,
    )

    setup_sakila_data = SQLExecuteQueryOperator(
        task_id='setup_sakila_data',
        conn_id='mysql_sakila',
        sql='mysql/02_sakila_data.sql',
        split_statements=True,
        autocommit=True,
    )

    setup_pagila_schema >> setup_pagila_data
    setup_sakila_schema >> setup_sakila_data

initialize_source_databases()