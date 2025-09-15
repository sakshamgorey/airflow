"""
Variables and Connections DAG Example

This DAG demonstrates how to use Airflow Variables and Connections:
- Variables: Store configuration values
- Connections: Store connection information for external systems
- Template rendering with Jinja2
- Dynamic task generation
"""

from datetime import datetime, timedelta
import json
from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.operators.dummy import DummyOperator
from airflow.models import Variable
from airflow.hooks.base import BaseHook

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
    'variables_connections_example',
    default_args=default_args,
    description='Demonstrating Airflow Variables and Connections',
    schedule_interval=timedelta(days=1),
    catchup=False,
    tags=['variables', 'connections', 'tutorial'],
)

def demonstrate_variables(**context):
    """Demonstrate how to use Airflow Variables"""
    print("=== Airflow Variables Demo ===")
    
    # Get variables (these should be set in Airflow UI)
    # Admin → Variables → Add Variable
    
    # Example variables to set in UI:
    # - api_endpoint: https://api.example.com
    # - batch_size: 1000
    # - environment: development
    
    try:
        api_endpoint = Variable.get("api_endpoint", default_var="https://httpbin.org/get")
        batch_size = Variable.get("batch_size", default_var=100)
        environment = Variable.get("environment", default_var="development")
        
        print(f"API Endpoint: {api_endpoint}")
        print(f"Batch Size: {batch_size}")
        print(f"Environment: {environment}")
        
        # Use variables in processing
        data = {
            'endpoint': api_endpoint,
            'batch_size': batch_size,
            'environment': environment,
            'processed_at': datetime.now().isoformat()
        }
        
        # Store result in XCom
        context['task_instance'].xcom_push(key='variables_data', value=data)
        
        return data
        
    except Exception as e:
        print(f"Error accessing variables: {e}")
        print("You can set variables in Airflow UI: Admin → Variables")
        return None

def demonstrate_connections(**context):
    """Demonstrate how to use Airflow Connections"""
    print("=== Airflow Connections Demo ===")
    
    # Get connection (should be set in Airflow UI)
    # Admin → Connections → Add Connection
    
    # Example connection to set in UI:
    # - Connection Id: my_http_connection
    # - Connection Type: HTTP
    # - Host: https://httpbin.org
    # - Port: 443
    
    try:
        # Get connection details
        connection = BaseHook.get_connection("my_http_connection")
        
        print(f"Connection ID: {connection.conn_id}")
        print(f"Connection Type: {connection.conn_type}")
        print(f"Host: {connection.host}")
        print(f"Port: {connection.port}")
        print(f"Login: {connection.login}")
        print(f"Password: {'*' * len(connection.password) if connection.password else 'None'}")
        
        # Use connection to make HTTP request
        import requests
        
        url = f"{connection.host}/get"
        response = requests.get(url, timeout=10)
        
        if response.status_code == 200:
            print(f"Successfully connected to {url}")
            data = response.json()
            
            connection_data = {
                'connection_id': connection.conn_id,
                'url': url,
                'status_code': response.status_code,
                'response_data': data,
                'timestamp': datetime.now().isoformat()
            }
            
            context['task_instance'].xcom_push(key='connection_data', value=connection_data)
            return connection_data
        else:
            raise Exception(f"HTTP request failed with status {response.status_code}")
            
    except Exception as e:
        print(f"Error accessing connection: {e}")
        print("You can set connections in Airflow UI: Admin → Connections")
        print("Example: Create connection 'my_http_connection' with type 'HTTP'")
        return None

def demonstrate_templating(**context):
    """Demonstrate Jinja2 templating in Airflow"""
    print("=== Jinja2 Templating Demo ===")
    
    # Get execution date from context
    execution_date = context['execution_date']
    task_instance = context['task_instance']
    
    # Access variables in templates
    api_endpoint = Variable.get("api_endpoint", default_var="https://httpbin.org/get")
    batch_size = Variable.get("batch_size", default_var=100)
    
    # Create template data
    template_data = {
        'execution_date': execution_date.isoformat(),
        'dag_id': context['dag'].dag_id,
        'task_id': context['task'].task_id,
        'api_endpoint': api_endpoint,
        'batch_size': batch_size,
        'formatted_date': execution_date.strftime('%Y-%m-%d'),
        'timestamp': datetime.now().isoformat()
    }
    
    print("Template Data:")
    for key, value in template_data.items():
        print(f"  {key}: {value}")
    
    # Demonstrate template rendering
    template_string = """
    DAG: {{ dag.dag_id }}
    Task: {{ task.task_id }}
    Execution Date: {{ execution_date }}
    API Endpoint: {{ var.value.api_endpoint }}
    Batch Size: {{ var.value.batch_size }}
    """
    
    print("\nTemplate String Example:")
    print(template_string)
    
    context['task_instance'].xcom_push(key='template_data', value=template_data)
    return template_data

def dynamic_task_generation(**context):
    """Demonstrate dynamic task generation based on variables"""
    print("=== Dynamic Task Generation Demo ===")
    
    # Get list of tasks from variable
    try:
        task_list = Variable.get("task_list", default_var='["task1", "task2", "task3"]')
        tasks = json.loads(task_list)
    except:
        tasks = ["task1", "task2", "task3"]
    
    print(f"Processing {len(tasks)} tasks: {tasks}")
    
    # Simulate processing each task
    results = []
    for i, task_name in enumerate(tasks):
        result = {
            'task_name': task_name,
            'task_number': i + 1,
            'status': 'completed',
            'processed_at': datetime.now().isoformat()
        }
        results.append(result)
        print(f"Processed {task_name}: {result}")
    
    context['task_instance'].xcom_push(key='dynamic_results', value=results)
    return results

def process_final_results(**context):
    """Process final results from all previous tasks"""
    print("=== Final Results Processing ===")
    
    # Get data from all previous tasks
    variables_data = context['task_instance'].xcom_pull(task_ids='demonstrate_variables', key='variables_data')
    connection_data = context['task_instance'].xcom_pull(task_ids='demonstrate_connections', key='connection_data')
    template_data = context['task_instance'].xcom_pull(task_ids='demonstrate_templating', key='template_data')
    dynamic_results = context['task_instance'].xcom_pull(task_ids='dynamic_task_generation', key='dynamic_results')
    
    # Combine all results
    final_results = {
        'variables_demo': variables_data,
        'connections_demo': connection_data,
        'templating_demo': template_data,
        'dynamic_tasks': dynamic_results,
        'summary': {
            'total_tasks_processed': len(dynamic_results) if dynamic_results else 0,
            'variables_accessed': bool(variables_data),
            'connections_used': bool(connection_data),
            'templates_rendered': bool(template_data),
            'final_timestamp': datetime.now().isoformat()
        }
    }
    
    print("Final Results Summary:")
    print(json.dumps(final_results['summary'], indent=2))
    
    context['task_instance'].xcom_push(key='final_results', value=final_results)
    return final_results

# Create tasks
start = DummyOperator(task_id='start', dag=dag)

variables_task = PythonOperator(
    task_id='demonstrate_variables',
    python_callable=demonstrate_variables,
    dag=dag,
)

connections_task = PythonOperator(
    task_id='demonstrate_connections',
    python_callable=demonstrate_connections,
    dag=dag,
)

templating_task = PythonOperator(
    task_id='demonstrate_templating',
    python_callable=demonstrate_templating,
    dag=dag,
)

dynamic_task = PythonOperator(
    task_id='dynamic_task_generation',
    python_callable=dynamic_task_generation,
    dag=dag,
)

final_task = PythonOperator(
    task_id='process_final_results',
    python_callable=process_final_results,
    dag=dag,
)

end = DummyOperator(task_id='end', dag=dag)

# Define workflow
start >> [variables_task, connections_task, templating_task, dynamic_task] >> final_task >> end

