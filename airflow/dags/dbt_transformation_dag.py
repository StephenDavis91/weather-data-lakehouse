from datetime import datetime, timedelta
from airflow import DAG
from airflow.operators.bash import BashOperator

# Default arguments
default_args = {
    'owner': 'data_engineer',
    'depends_on_past': False,
    'start_date': datetime(2024, 1, 1),
    'email_on_failure': False,
    'email_on_retry': False,
    'retries': 1,
    'retry_delay': timedelta(minutes=5),
}

# dbt commands
DBT_PROJECT_DIR = '/opt/airflow/dbt_project'
DBT_PROFILES_DIR = '/opt/airflow/dbt_project'

with DAG(
    dag_id='dbt_weather_transformation',
    default_args=default_args,
    description='Transform weather data through bronze -> silver -> gold layers using dbt',
    schedule_interval='15 */3 * * *',  # Run every 3 hours at :15 past (after extraction)
    catchup=False,
    tags=['weather', 'dbt', 'transformation'],
) as dag:

    # Task 1: dbt debug (check connection)
    dbt_debug = BashOperator(
        task_id='dbt_debug',
        bash_command=f'cd {DBT_PROJECT_DIR} && dbt debug --profiles-dir {DBT_PROFILES_DIR}',
    )
    
    # Task 2: dbt deps (install dependencies if any)
    dbt_deps = BashOperator(
        task_id='dbt_deps',
        bash_command=f'cd {DBT_PROJECT_DIR} && dbt deps --profiles-dir {DBT_PROFILES_DIR}',
    )
    
    # Task 3: dbt run (execute models)
    dbt_run = BashOperator(
        task_id='dbt_run',
        bash_command=f'cd {DBT_PROJECT_DIR} && dbt run --profiles-dir {DBT_PROFILES_DIR}',
    )
    
    # Task 4: dbt test (run data quality tests)
    dbt_test = BashOperator(
        task_id='dbt_test',
        bash_command=f'cd {DBT_PROJECT_DIR} && dbt test --profiles-dir {DBT_PROFILES_DIR}',
    )
    
    # Task 5: dbt docs generate
    dbt_docs_generate = BashOperator(
        task_id='dbt_docs_generate',
        bash_command=f'cd {DBT_PROJECT_DIR} && dbt docs generate --profiles-dir {DBT_PROFILES_DIR}',
    )
    
    # Define task dependencies
    dbt_debug >> dbt_deps >> dbt_run >> dbt_test >> dbt_docs_generate