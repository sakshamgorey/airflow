"""
Sensor Example DAG - Understanding Airflow Sensors

This DAG demonstrates how to use Airflow sensors to wait for external conditions:
- FileSensor: Wait for a file to appear
- HttpSensor: Wait for an HTTP endpoint to be available
- TimeDeltaSensor: Wait for a specific time period
- Custom sensor logic
"""

from datetime import datetime, timedelta
import os
from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.operators.dummy import DummyOperator
from airflow.sensors.filesystem import FileSensor
from airflow.sensors.http_sensor import HttpSensor
from airflow.sensors.time_delta import TimeDeltaSensor

default_args = {
    'owner': 'airflow',
    'depends_on_past': False,
    'start_date': datetime(2024, 1, 1),
    'email_on_failure': False,
    'email_on_retry': False,
    'retries': 1,
    'retry_delay': timedelta(minutes=1),
}

dag = DAG(
    'sensor_example',
    default_args=default_args,
    description='Demonstrating Airflow sensors',
    schedule_interval=timedelta(hours=1),  # Run every hour
    catchup=False,
    tags=['sensors', 'tutorial'],
)

def create_test_file():
    """Create a test file for the FileSensor to detect"""
    test_file_path = '/tmp/airflow_test_file.txt'
    
    with open(test_file_path, 'w') as f:
        f.write(f"Test file created at {datetime.now()}\n")
        f.write("This file was created for Airflow sensor testing\n")
    
    print(f"Created test file: {test_file_path}")
    return test_file_path

def process_file_data(**context):
    """Process the file that was detected by the sensor"""
    file_path = context['task_instance'].xcom_pull(task_ids='create_test_file')
    
    print(f"Processing file: {file_path}")
    
    if os.path.exists(file_path):
        with open(file_path, 'r') as f:
            content = f.read()
        
        print("File content:")
        print(content)
        
        # Clean up the file
        os.remove(file_path)
        print(f"Removed file: {file_path}")
        
        return f"Processed file: {file_path}"
    else:
        raise Exception(f"File not found: {file_path}")

def check_api_availability(**context):
    """Check if an API endpoint is available"""
    import requests
    
    # Using a public API for testing
    api_url = "https://httpbin.org/status/200"
    
    try:
        response = requests.get(api_url, timeout=10)
        if response.status_code == 200:
            print(f"API is available: {api_url}")
            return "API is available"
        else:
            raise Exception(f"API returned status code: {response.status_code}")
    except Exception as e:
        print(f"API check failed: {e}")
        raise

def process_after_api_check(**context):
    """Process data after API availability is confirmed"""
    print("API is available, proceeding with data processing...")
    
    # Simulate API data processing
    mock_data = {
        'status': 'success',
        'timestamp': datetime.now().isoformat(),
        'data_points': [1, 2, 3, 4, 5]
    }
    
    print(f"Processed API data: {mock_data}")
    return mock_data

def wait_and_process(**context):
    """Task that runs after a time delay"""
    print("Time delay completed, processing data...")
    
    # Simulate some processing that depends on time
    current_time = datetime.now()
    print(f"Current time: {current_time}")
    
    # Simulate time-dependent processing
    if current_time.hour < 12:
        period = "morning"
    elif current_time.hour < 18:
        period = "afternoon"
    else:
        period = "evening"
    
    result = {
        'period': period,
        'processed_at': current_time.isoformat(),
        'message': f"Data processed during {period} hours"
    }
    
    print(f"Time-based processing result: {result}")
    return result

def custom_sensor_logic(**context):
    """Custom sensor logic to check for specific conditions"""
    import random
    
    # Simulate checking for a specific condition
    # In real scenarios, this could be checking database status, 
    # external service availability, etc.
    
    condition_met = random.choice([True, False])  # Random for demo
    
    if condition_met:
        print("Custom condition is met!")
        return "condition_met"
    else:
        print("Custom condition not met, will retry...")
        raise Exception("Condition not met yet")

def process_after_custom_sensor(**context):
    """Process after custom sensor condition is met"""
    print("Custom sensor condition met, processing data...")
    
    # Simulate processing that depends on the custom condition
    result = {
        'status': 'success',
        'condition_checked': True,
        'processed_at': datetime.now().isoformat()
    }
    
    print(f"Custom sensor processing result: {result}")
    return result

# Create tasks
start = DummyOperator(task_id='start', dag=dag)

# File sensor example
create_file = PythonOperator(
    task_id='create_test_file',
    python_callable=create_test_file,
    dag=dag,
)

wait_for_file = FileSensor(
    task_id='wait_for_file',
    filepath='/tmp/airflow_test_file.txt',
    poke_interval=30,  # Check every 30 seconds
    timeout=300,  # Timeout after 5 minutes
    mode='poke',
    dag=dag,
)

process_file = PythonOperator(
    task_id='process_file_data',
    python_callable=process_file_data,
    dag=dag,
)

# HTTP sensor example
wait_for_api = HttpSensor(
    task_id='wait_for_api',
    http_conn_id='http_default',  # You can configure this in Airflow UI
    endpoint='https://httpbin.org/status/200',
    request_params={},
    response_check=lambda response: response.status_code == 200,
    poke_interval=60,  # Check every minute
    timeout=600,  # Timeout after 10 minutes
    mode='poke',
    dag=dag,
)

check_api = PythonOperator(
    task_id='check_api_availability',
    python_callable=check_api_availability,
    dag=dag,
)

process_api_data = PythonOperator(
    task_id='process_after_api_check',
    python_callable=process_after_api_check,
    dag=dag,
)

# Time delta sensor example
wait_for_time = TimeDeltaSensor(
    task_id='wait_for_time',
    delta=timedelta(minutes=2),  # Wait for 2 minutes
    dag=dag,
)

process_after_time = PythonOperator(
    task_id='wait_and_process',
    python_callable=wait_and_process,
    dag=dag,
)

# Custom sensor example
custom_sensor = PythonOperator(
    task_id='custom_sensor_logic',
    python_callable=custom_sensor_logic,
    retries=5,  # Retry up to 5 times
    retry_delay=timedelta(seconds=30),  # Wait 30 seconds between retries
    dag=dag,
)

process_after_custom = PythonOperator(
    task_id='process_after_custom_sensor',
    python_callable=process_after_custom_sensor,
    dag=dag,
)

end = DummyOperator(task_id='end', dag=dag)

# Define workflow
start >> create_file >> wait_for_file >> process_file >> end
start >> wait_for_api >> check_api >> process_api_data >> end
start >> wait_for_time >> process_after_time >> end
start >> custom_sensor >> process_after_custom >> end

