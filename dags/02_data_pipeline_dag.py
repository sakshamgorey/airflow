"""
Data Pipeline DAG Example - ETL Process

This DAG demonstrates a complete ETL (Extract, Transform, Load) pipeline:
- Extract: Fetch data from multiple sources
- Transform: Process and clean the data
- Load: Store the processed data
- Error handling and branching
"""

from datetime import datetime, timedelta
import json
import random
from airflow import DAG
from airflow.operators.python import PythonOperator, BranchPythonOperator
from airflow.operators.dummy import DummyOperator
from airflow.utils.trigger_rule import TriggerRule

default_args = {
    'owner': 'airflow',
    'depends_on_past': False,
    'start_date': datetime(2024, 1, 1),
    'email_on_failure': False,
    'email_on_retry': False,
    'retries': 2,
    'retry_delay': timedelta(minutes=1),
}

dag = DAG(
    'data_pipeline_example',
    default_args=default_args,
    description='A complete ETL data pipeline example',
    schedule_interval=timedelta(hours=6),  # Run every 6 hours
    catchup=False,
    tags=['etl', 'data-pipeline'],
)

# Global variable to store data between tasks
pipeline_data = {}

def extract_data_from_source_a(**context):
    """Extract data from source A (simulated API call)"""
    print("Extracting data from Source A...")
    
    # Simulate API call with some data
    data = {
        'source': 'A',
        'timestamp': datetime.now().isoformat(),
        'records': [
            {'id': 1, 'name': 'John Doe', 'value': 100},
            {'id': 2, 'name': 'Jane Smith', 'value': 200},
            {'id': 3, 'name': 'Bob Johnson', 'value': 150},
        ]
    }
    
    # Store in XCom for other tasks to access
    context['task_instance'].xcom_push(key='source_a_data', value=data)
    pipeline_data['source_a'] = data
    
    print(f"Extracted {len(data['records'])} records from Source A")
    return data

def extract_data_from_source_b(**context):
    """Extract data from source B (simulated database query)"""
    print("Extracting data from Source B...")
    
    # Simulate database query
    data = {
        'source': 'B',
        'timestamp': datetime.now().isoformat(),
        'records': [
            {'id': 4, 'name': 'Alice Brown', 'value': 300},
            {'id': 5, 'name': 'Charlie Wilson', 'value': 250},
        ]
    }
    
    context['task_instance'].xcom_push(key='source_b_data', value=data)
    pipeline_data['source_b'] = data
    
    print(f"Extracted {len(data['records'])} records from Source B")
    return data

def transform_data(**context):
    """Transform and clean the extracted data"""
    print("Transforming data...")
    
    # Get data from previous tasks
    source_a_data = context['task_instance'].xcom_pull(task_ids='extract_source_a', key='source_a_data')
    source_b_data = context['task_instance'].xcom_pull(task_ids='extract_source_b', key='source_b_data')
    
    # Combine data from both sources
    all_records = source_a_data['records'] + source_b_data['records']
    
    # Transform data (add calculated fields, clean data, etc.)
    transformed_records = []
    for record in all_records:
        transformed_record = {
            'id': record['id'],
            'name': record['name'].upper(),  # Convert to uppercase
            'value': record['value'],
            'value_category': 'High' if record['value'] > 200 else 'Low',
            'processed_at': datetime.now().isoformat()
        }
        transformed_records.append(transformed_record)
    
    transformed_data = {
        'total_records': len(transformed_records),
        'high_value_count': len([r for r in transformed_records if r['value_category'] == 'High']),
        'low_value_count': len([r for r in transformed_records if r['value_category'] == 'Low']),
        'records': transformed_records
    }
    
    context['task_instance'].xcom_push(key='transformed_data', value=transformed_data)
    pipeline_data['transformed'] = transformed_data
    
    print(f"Transformed {transformed_data['total_records']} records")
    print(f"High value records: {transformed_data['high_value_count']}")
    print(f"Low value records: {transformed_data['low_value_count']}")
    
    return transformed_data

def decide_load_strategy(**context):
    """Decide which load strategy to use based on data volume"""
    transformed_data = context['task_instance'].xcom_pull(task_ids='transform_data', key='transformed_data')
    
    total_records = transformed_data['total_records']
    
    if total_records > 10:
        return 'load_to_warehouse'
    else:
        return 'load_to_database'

def load_to_database(**context):
    """Load data to database (simulated)"""
    print("Loading data to database...")
    
    transformed_data = context['task_instance'].xcom_pull(task_ids='transform_data', key='transformed_data')
    
    # Simulate database insertion
    for record in transformed_data['records']:
        print(f"Inserting record {record['id']}: {record['name']} - {record['value']}")
    
    print(f"Successfully loaded {transformed_data['total_records']} records to database")
    return f"Loaded {transformed_data['total_records']} records to database"

def load_to_warehouse(**context):
    """Load data to data warehouse (simulated)"""
    print("Loading data to data warehouse...")
    
    transformed_data = context['task_instance'].xcom_pull(task_ids='transform_data', key='transformed_data')
    
    # Simulate warehouse loading with batch processing
    batch_size = 3
    for i in range(0, len(transformed_data['records']), batch_size):
        batch = transformed_data['records'][i:i + batch_size]
        print(f"Loading batch {i//batch_size + 1}: {len(batch)} records")
    
    print(f"Successfully loaded {transformed_data['total_records']} records to warehouse")
    return f"Loaded {transformed_data['total_records']} records to warehouse"

def generate_report(**context):
    """Generate a summary report"""
    print("Generating report...")
    
    transformed_data = context['task_instance'].xcom_pull(task_ids='transform_data', key='transformed_data')
    
    report = {
        'execution_date': context['execution_date'].isoformat(),
        'total_records_processed': transformed_data['total_records'],
        'high_value_records': transformed_data['high_value_count'],
        'low_value_records': transformed_data['low_value_count'],
        'processing_status': 'completed',
        'generated_at': datetime.now().isoformat()
    }
    
    # Save report (simulated)
    print("Report generated:")
    print(json.dumps(report, indent=2))
    
    context['task_instance'].xcom_push(key='report', value=report)
    return report

def handle_failure(**context):
    """Handle pipeline failures"""
    print("Pipeline failed! Sending alert...")
    print(f"Failed task: {context['task_instance'].task_id}")
    print(f"Execution date: {context['execution_date']}")
    return "Failure handled"

# Create tasks
start = DummyOperator(task_id='start', dag=dag)

extract_a = PythonOperator(
    task_id='extract_source_a',
    python_callable=extract_data_from_source_a,
    dag=dag,
)

extract_b = PythonOperator(
    task_id='extract_source_b',
    python_callable=extract_data_from_source_b,
    dag=dag,
)

transform = PythonOperator(
    task_id='transform_data',
    python_callable=transform_data,
    dag=dag,
)

decide_strategy = BranchPythonOperator(
    task_id='decide_load_strategy',
    python_callable=decide_load_strategy,
    dag=dag,
)

load_db = PythonOperator(
    task_id='load_to_database',
    python_callable=load_to_database,
    dag=dag,
)

load_warehouse = PythonOperator(
    task_id='load_to_warehouse',
    python_callable=load_to_warehouse,
    dag=dag,
)

generate_report_task = PythonOperator(
    task_id='generate_report',
    python_callable=generate_report,
    trigger_rule=TriggerRule.NONE_FAILED_MIN_ONE_SUCCESS,
    dag=dag,
)

failure_handler = PythonOperator(
    task_id='handle_failure',
    python_callable=handle_failure,
    trigger_rule=TriggerRule.ONE_FAILED,
    dag=dag,
)

end = DummyOperator(
    task_id='end',
    trigger_rule=TriggerRule.NONE_FAILED_MIN_ONE_SUCCESS,
    dag=dag,
)

# Define workflow
start >> [extract_a, extract_b] >> transform >> decide_strategy >> [load_db, load_warehouse] >> generate_report_task >> end
[load_db, load_warehouse] >> failure_handler

