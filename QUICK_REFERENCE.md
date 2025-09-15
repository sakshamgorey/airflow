# Airflow Quick Reference Guide

## 🚀 Quick Start Commands

```bash
# Start Airflow
./start_airflow.sh
# OR
export AIRFLOW_UID=50000
docker-compose up -d

# Stop Airflow
docker-compose down

# View logs
docker-compose logs -f airflow-scheduler
docker-compose logs -f airflow-webserver

# Access Airflow container
docker-compose exec airflow-webserver bash
```

## 📊 Airflow UI Access

- **URL**: http://localhost:8080
- **Username**: admin
- **Password**: admin

## 🔧 Common Airflow CLI Commands

```bash
# List DAGs
docker-compose exec airflow-webserver airflow dags list

# Test DAG syntax
docker-compose exec airflow-webserver airflow dags test <dag_id> <execution_date>

# Trigger DAG manually
docker-compose exec airflow-webserver airflow dags trigger <dag_id>

# Pause/Unpause DAG
docker-compose exec airflow-webserver airflow dags pause <dag_id>
docker-compose exec airflow-webserver airflow dags unpause <dag_id>

# View DAG structure
docker-compose exec airflow-webserver airflow dags show <dag_id>

# List task instances
docker-compose exec airflow-webserver airflow tasks list <dag_id>
```

## 📝 DAG Structure Template

```python
from datetime import datetime, timedelta
from airflow import DAG
from airflow.operators.python import PythonOperator

# Default arguments
default_args = {
    'owner': 'airflow',
    'depends_on_past': False,
    'start_date': datetime(2024, 1, 1),
    'email_on_failure': False,
    'email_on_retry': False,
    'retries': 1,
    'retry_delay': timedelta(minutes=5),
}

# Define DAG
dag = DAG(
    'my_dag',
    default_args=default_args,
    description='My DAG description',
    schedule_interval=timedelta(days=1),
    catchup=False,
    tags=['tag1', 'tag2'],
)

# Define tasks
def my_function(**context):
    # Your task logic here
    return "result"

task1 = PythonOperator(
    task_id='my_task',
    python_callable=my_function,
    dag=dag,
)

# Define dependencies
task1
```

## 🔗 Task Dependencies

```python
# Linear dependency
task1 >> task2 >> task3

# Parallel tasks
[task1, task2, task3] >> task4

# Complex dependencies
task1 >> [task2, task3] >> task4 >> [task5, task6] >> task7
```

## 📊 Common Operators

### Python Operator
```python
from airflow.operators.python import PythonOperator

def my_function(**context):
    return "Hello World"

task = PythonOperator(
    task_id='my_task',
    python_callable=my_function,
    dag=dag,
)
```

### Bash Operator
```python
from airflow.operators.bash import BashOperator

task = BashOperator(
    task_id='bash_task',
    bash_command='echo "Hello from bash"',
    dag=dag,
)
```

### Dummy Operator
```python
from airflow.operators.dummy import DummyOperator

task = DummyOperator(
    task_id='dummy_task',
    dag=dag,
)
```

### Branch Python Operator
```python
from airflow.operators.python import BranchPythonOperator

def decide_branch(**context):
    return 'branch_a' if condition else 'branch_b'

branch_task = BranchPythonOperator(
    task_id='branch_task',
    python_callable=decide_branch,
    dag=dag,
)
```

## 🔍 Sensors

### File Sensor
```python
from airflow.sensors.filesystem import FileSensor

file_sensor = FileSensor(
    task_id='wait_for_file',
    filepath='/path/to/file.txt',
    poke_interval=30,
    timeout=300,
    mode='poke',
    dag=dag,
)
```

### HTTP Sensor
```python
from airflow.sensors.http_sensor import HttpSensor

http_sensor = HttpSensor(
    task_id='wait_for_api',
    http_conn_id='my_http_connection',
    endpoint='/api/health',
    request_params={},
    response_check=lambda response: response.status_code == 200,
    poke_interval=60,
    timeout=600,
    mode='poke',
    dag=dag,
)
```

## 📤 XCom (Cross-Communication)

```python
# Push data to XCom
def push_data(**context):
    context['task_instance'].xcom_push(key='my_key', value='my_value')
    return 'my_value'

# Pull data from XCom
def pull_data(**context):
    data = context['task_instance'].xcom_pull(
        task_ids='push_task', 
        key='my_key'
    )
    return data
```

## 🔧 Variables and Connections

### Variables
```python
from airflow.models import Variable

# Get variable
api_endpoint = Variable.get("api_endpoint", default_var="https://api.example.com")

# Set variable (in code)
Variable.set("my_var", "my_value")
```

### Connections
```python
from airflow.hooks.base import BaseHook

# Get connection
connection = BaseHook.get_connection("my_connection")
host = connection.host
port = connection.port
login = connection.login
password = connection.password
```

## 🎨 Jinja2 Templating

```python
# In task parameters
task = BashOperator(
    task_id='template_task',
    bash_command='echo "DAG: {{ dag.dag_id }}, Task: {{ task.task_id }}"',
    dag=dag,
)

# Access variables in templates
bash_command='curl {{ var.value.api_endpoint }}'

# Access execution date
bash_command='echo "{{ execution_date }}"'
```

## 🚨 Error Handling

### Retries
```python
task = PythonOperator(
    task_id='retry_task',
    python_callable=my_function,
    retries=3,
    retry_delay=timedelta(minutes=5),
    dag=dag,
)
```

### Trigger Rules
```python
from airflow.utils.trigger_rule import TriggerRule

task = PythonOperator(
    task_id='conditional_task',
    python_callable=my_function,
    trigger_rule=TriggerRule.NONE_FAILED_MIN_ONE_SUCCESS,
    dag=dag,
)
```

## 📅 Scheduling

```python
# Cron expression
schedule_interval='0 0 * * *'  # Daily at midnight

# Timedelta
schedule_interval=timedelta(hours=6)  # Every 6 hours

# None (manual trigger only)
schedule_interval=None

# Preset
schedule_interval='@daily'
schedule_interval='@hourly'
schedule_interval='@weekly'
```

## 🔍 Debugging

### View Task Logs
1. Go to Airflow UI
2. Navigate to DAG → Task Instance
3. Click on "Log" button

### Check DAG Syntax
```bash
docker-compose exec airflow-webserver airflow dags test <dag_id> <date>
```

### View XCom Data
1. Go to Airflow UI
2. Navigate to DAG → Task Instance
3. Click on "XCom" button

## 📚 Useful Links

- [Airflow Documentation](https://airflow.apache.org/docs/)
- [Airflow Operators](https://airflow.apache.org/docs/apache-airflow/stable/operators/index.html)
- [Airflow Concepts](https://airflow.apache.org/docs/apache-airflow/stable/concepts/index.html)
- [Airflow Tutorial](https://airflow.apache.org/docs/apache-airflow/stable/tutorial.html)

## 🎯 Best Practices

1. **Use meaningful task IDs**: `extract_data` instead of `task1`
2. **Add descriptions**: Help others understand your DAG
3. **Use tags**: Organize DAGs by purpose
4. **Handle errors**: Use retries and proper error handling
5. **Test DAGs**: Always test before deploying
6. **Use variables**: Store configuration in variables
7. **Document DAGs**: Add docstrings and comments
8. **Monitor performance**: Use Airflow UI to track execution

