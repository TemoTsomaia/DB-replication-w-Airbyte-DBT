from airflow.sdk import dag, task
from airflow.providers.standard.operators.bash import BashOperator
from airflow.providers.snowflake.hooks.snowflake import SnowflakeHook
import pendulum

ADMIN_ROLES = {'ACCOUNTADMIN', 'SECURITYADMIN', 'SYSADMIN', 'ORGADMIN'}

SNOWFLAKE_CONN_ID = 'snowflake_dev'

# dbt lives in its own virtualenv (see Dockerfile) so its dependency set never
# has to be reconciled with Airflow's. Invoked by absolute path rather than by
# activating the venv.
DBT_BIN = '/opt/dbt_venv/bin/dbt'
DBT_PROJECT_DIR = '/opt/airflow/dbt/sada_analytics'
DBT_PROFILES_DIR = '/opt/airflow/dbt'


@dag(
    dag_id='dbt_transform_pipeline',
    start_date=pendulum.datetime(2026, 1, 1, tz="UTC"),
    schedule=None,
    catchup=False,
    tags=['dbt', 'Snowflake', 'Transform']
)
def dbt_transform_pipeline():
    """
    Builds the sada_analytics dbt project in Snowflake: raw SADA_DB
    (read-only) -> ANALYTICS_DB staging / intermediate / marts / analytics.

    Runs after airbyte_elt_sync_pipeline, which this DAG is triggered by.
    """

    @task
    def dbt_credentials() -> dict[str, str]:
        """
        Translates the `snowflake_dev` Airflow connection into the environment
        dbt expects, and refuses to hand over an admin role.
        """
        conn = SnowflakeHook.get_connection(SNOWFLAKE_CONN_ID)
        extra = conn.extra_dejson

        required = ('account', 'warehouse', 'database', 'role', 'private_key_file')
        missing = [key for key in required if not extra.get(key)]
        if missing:
            raise ValueError(
                f"Connection '{SNOWFLAKE_CONN_ID}' is missing required extra "
                f"field(s): {', '.join(missing)}."
            )

        role = extra['role']
        if role.upper() in ADMIN_ROLES:
            raise ValueError(
                f"dbt must build under a development role, but '{SNOWFLAKE_CONN_ID}' "
                f"is configured with '{role}'."
            )

        return {
            'DBT_SNOWFLAKE_ACCOUNT': extra['account'],
            'DBT_SNOWFLAKE_USER': conn.login,
            'DBT_SNOWFLAKE_ROLE': role,
            'DBT_SNOWFLAKE_WAREHOUSE': extra['warehouse'],
            'DBT_SNOWFLAKE_DATABASE': extra['database'],
            'DBT_SNOWFLAKE_PRIVATE_KEY_PATH': extra['private_key_file'],
        }

    credentials = dbt_credentials()

    dbt_task_defaults = {
        'cwd': DBT_PROJECT_DIR,
        'env': credentials,
        'append_env': True,
    }

    dbt_debug = BashOperator(
        task_id='dbt_debug',
        bash_command=f'{DBT_BIN} debug --profiles-dir {DBT_PROFILES_DIR}',
        **dbt_task_defaults,
    )

    # Checks all 31 declared raw tables (12h warn / 24h error, set in sources.yml).
    dbt_source_freshness = BashOperator(
        task_id='dbt_source_freshness',
        bash_command=f'{DBT_BIN} source freshness --profiles-dir {DBT_PROFILES_DIR}',
        **dbt_task_defaults,
    )

    # `build` rather than `run` then `test`: build interleaves them in DAG order,
    # so a failing test stops its downstream models instead of letting the whole
    # graph materialise on top of data already known to be wrong.
    dbt_build = BashOperator(
        task_id='dbt_build',
        bash_command=f'{DBT_BIN} build --profiles-dir {DBT_PROFILES_DIR}',
        trigger_rule='all_done',
        **dbt_task_defaults,
    )

    dbt_docs_generate = BashOperator(
        task_id='dbt_docs_generate',
        bash_command=f'{DBT_BIN} docs generate --static --profiles-dir {DBT_PROFILES_DIR}',
        **dbt_task_defaults,
    )

    @task
    def verify_transformation():
        """
        Reports what the build actually landed, from outside dbt.
        """
        hook = SnowflakeHook(snowflake_conn_id=SNOWFLAKE_CONN_ID)

        user, role, database = hook.get_first(
            "SELECT CURRENT_USER(), CURRENT_ROLE(), CURRENT_DATABASE()"
        )
        print(f"Connected to Snowflake as user={user}, role={role}, database={database}")

        if role.upper() in ADMIN_ROLES:
            raise ValueError(
                f"Airflow must operate under a development role, but connected as '{role}'."
            )

        objects = hook.get_records(
            """
            SELECT table_schema,
                   table_name,
                   table_type,
                   COALESCE(row_count, 0) AS row_count
            FROM ANALYTICS_DB.INFORMATION_SCHEMA.TABLES
            WHERE table_schema IN ('STAGING', 'INTERMEDIATE', 'MARTS', 'ANALYTICS')
            ORDER BY table_schema, table_name
            """
        )

        if not objects:
            raise ValueError(
                "No models found in ANALYTICS_DB - dbt build reported success but "
                "landed nothing, which usually means it wrote to a different database."
            )

        for schema, name, table_type, row_count in objects:
            print(f"{schema}.{name} ({table_type}): {row_count} rows")

        print(f"{len(objects)} objects built across ANALYTICS_DB.")

    (
        credentials
        >> dbt_debug
        >> dbt_source_freshness
        >> dbt_build
        >> dbt_docs_generate
        >> verify_transformation()
    )


dbt_transform_pipeline()
