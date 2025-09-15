"""
Basic DAG Example - Understanding Airflow Fundamentals

This DAG demonstrates the core concepts of Apache Airflow:
- DAG definition and scheduling
- Task definition using operators
- Task dependencies and workflow
- Variables and templating
"""

from datetime import datetime, timedelta
from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.operators.bash import BashOperator
from airflow.operators.dummy import DummyOperator

# Default arguments for the DAG
default_args = {
    'owner': 'airflow',
    'depends_on_past': False,
    'start_date': datetime(2024, 1, 1),
    'email_on_failure': False,
    'email_on_retry': False,
    'retries': 1,
    'retry_delay': timedelta(minutes=5),
}

# Define the DAG
dag = DAG(
    'basic_dag_example',
    default_args=default_args,
    description='A basic DAG to understand Airflow concepts',
    schedule_interval=timedelta(days=1),  # Run daily
    catchup=False,
    tags=['tutorial', 'basic'],
)

# Define tasks
def print_hello():
    """Simple Python function to print hello"""
    print("Hello from Airflow!")
    return "Hello World!"

def print_goodbye():
    """Simple Python function to print goodbye"""
    print("Goodbye from Airflow!")
    return "Goodbye World!"

def process_data(**context):
    """Function that processes data and uses Airflow context"""
    # Get task instance information
    task_instance = context['task_instance']
    execution_date = context['execution_date']
    
    print(f"Processing data for execution date: {execution_date}")
    print(f"Task ID: {task_instance.task_id}")
    
    # Simulate some data processing
    data = [1, 2, 3, 4, 5]
    processed_data = [x * 2 for x in data]
    
    print(f"Original data: {data}")
    print(f"Processed data: {processed_data}")
    
    return processed_data

# Create tasks using operators
start_task = DummyOperator(
    task_id='start',
    dag=dag,
)

hello_task = PythonOperator(
    task_id='print_hello',
    python_callable=print_hello,
    dag=dag,
)

process_task = PythonOperator(
    task_id='process_data',
    python_callable=process_data,
    dag=dag,
)

bash_task = BashOperator(
    task_id='bash_command',
    bash_command='echo "This is a bash command running in Airflow" && date',
    dag=dag,
)

goodbye_task = PythonOperator(
    task_id='print_goodbye',
    python_callable=print_goodbye,
    dag=dag,
)

end_task = DummyOperator(
    task_id='end',
    dag=dag,
)

# Define task dependencies (workflow)
start_task >> hello_task >> process_task >> bash_task >> goodbye_task >> end_task

