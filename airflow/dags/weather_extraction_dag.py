from datetime import datetime, timedelta
from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.operators.bash import BashOperator
import sys
import os

# Add scripts directory to path
sys.path.insert(0, os.path.join(os.environ.get('AIRFLOW_HOME', '/opt/airflow'), 'scripts'))

from extractors.noaa_weather_extractor import NOAAWeatherExtractor


# Default arguments for the DAG
default_args = {
    'owner': 'data_engineer',
    'depends_on_past': False,
    'start_date': datetime(2024, 1, 1),
    'email_on_failure': False,
    'email_on_retry': False,
    'retries': 2,
    'retry_delay': timedelta(minutes=5),
    'execution_timeout': timedelta(minutes=30),  # Increased for 50-state extraction
}


def extract_weather_data(**context):
    """
    Task to extract weather data from NOAA API for ALL 50 US states + DC.
    """
    output_path = os.getenv('DATA_BRONZE_PATH', '/opt/airflow/data/bronze')
    
    # Extract all 50 states + DC
    # PARALLEL PROCESSING: 5 states at once
    # 8 stations per state = ~400 API calls
    # With 0.1s delay + parallelization = ~15-20 seconds total!
    extractor = NOAAWeatherExtractor(
        output_path=output_path,
        request_delay=0.1  # 100ms between API calls - fast but safe
    )
    
    # Extract data for ALL states with parallel processing
    filepath = extractor.extract_weather_data_multi_state(
        states=None,  # Use all states
        stations_per_state=8,
        parallel=True,  # Enable parallel processing
        max_workers=5   # Process 5 states simultaneously
    )
    
    if filepath:
        # Push filepath to XCom for downstream tasks
        context['task_instance'].xcom_push(key='weather_file_path', value=filepath)
        print(f"Successfully extracted weather data from all US states to: {filepath}")
        return filepath
    else:
        raise Exception("Weather data extraction failed")


def validate_extraction(**context):
    """
    Task to validate that the extraction was successful.
    """
    import pyarrow.parquet as pq
    
    # Pull filepath from XCom
    filepath = context['task_instance'].xcom_pull(
        task_ids='extract_weather_data',
        key='weather_file_path'
    )
    
    if not filepath or not os.path.exists(filepath):
        raise Exception(f"File not found: {filepath}")
    
    # Read and validate parquet file
    table = pq.read_table(filepath)
    df = table.to_pandas()
    
    print(f"Validation Results:")
    print(f"  - File: {filepath}")
    print(f"  - Rows: {len(df)}")
    print(f"  - Columns: {len(df.columns)}")
    print(f"  - File size: {os.path.getsize(filepath) / 1024:.2f} KB")
    print(f"\nSample data:")
    print(df.head())
    
    if len(df) == 0:
        raise Exception("Extracted file contains no data")
    
    return True


# Create the DAG
with DAG(
    dag_id='weather_data_extraction',
    default_args=default_args,
    description='Extract weather data from NOAA API and save to bronze layer',
    schedule_interval='0 */3 * * *',  # Run every 3 hours (8x per day)
    catchup=False,
    tags=['weather', 'extraction', 'bronze'],
) as dag:
    
    # Task 1: Extract weather data
    extract_task = PythonOperator(
        task_id='extract_weather_data',
        python_callable=extract_weather_data,
        provide_context=True,
    )
    
    # Task 2: Validate extraction
    validate_task = PythonOperator(
        task_id='validate_extraction',
        python_callable=validate_extraction,
        provide_context=True,
    )
    
    # Task 3: Log completion
    complete_task = BashOperator(
        task_id='log_completion',
        bash_command='echo "Weather data extraction pipeline completed successfully at $(date)"',
    )
    
    # Define task dependencies
    extract_task >> validate_task >> complete_task