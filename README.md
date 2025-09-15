# Apache Airflow Learning Project

This project is designed to help you understand Apache Airflow through practical examples and hands-on experience. It includes multiple DAGs that demonstrate different Airflow concepts and features.

## 🎯 What is Apache Airflow?

Apache Airflow is an open-source platform to programmatically author, schedule, and monitor workflows. It's particularly popular for data engineering tasks and ETL (Extract, Transform, Load) pipelines.

### Key Concepts:

- **DAG (Directed Acyclic Graph)**: A collection of tasks with dependencies
- **Task**: A unit of work in a DAG
- **Operator**: A template for a task (Python, Bash, etc.)
- **Scheduler**: Monitors DAGs and triggers task execution
- **Executor**: Runs the actual tasks
- **XCom**: Cross-communication between tasks

## 🏗️ Project Structure

```
airflow/
├── docker-compose.yaml          # Airflow setup with Docker
├── dags/                        # Directory containing DAG files
│   ├── 01_basic_dag.py         # Basic Airflow concepts
│   ├── 02_data_pipeline_dag.py # ETL pipeline example
│   └── 03_sensor_example_dag.py # Sensor examples
├── logs/                        # Airflow logs (created automatically)
├── plugins/                     # Custom plugins (empty for now)
├── config/                      # Configuration files
└── README.md                    # This file
```

## 🚀 Getting Started

### Prerequisites

- Docker and Docker Compose installed
- At least 4GB of RAM available
- Basic understanding of Python

### Quick Start

1. **Clone or download this project**
   ```bash
   cd airflow
   ```

2. **Set up the environment (macOS/Linux)**
   ```bash
   export AIRFLOW_UID=50000
   ```

3. **Start Airflow**
   ```bash
   docker-compose up -d
   ```

4. **Access the Airflow UI**
   - Open your browser and go to: http://localhost:8080
   - Username: `admin`
   - Password: `admin`

5. **Stop Airflow**
   ```bash
   docker-compose down
   ```

## 📚 DAG Examples Explained

### 1. Basic DAG (`01_basic_dag.py`)

**Purpose**: Learn fundamental Airflow concepts

**What it demonstrates**:
- DAG definition and scheduling
- Different types of operators (Python, Bash, Dummy)
- Task dependencies and workflow
- Context variables and XCom

**Key Concepts**:
- `schedule_interval`: How often the DAG runs
- `default_args`: Common settings for all tasks
- Task dependencies using `>>` operator
- Python functions as callables

**Workflow**:
```
start → print_hello → process_data → bash_command → print_goodbye → end
```

### 2. Data Pipeline DAG (`02_data_pipeline_dag.py`)

**Purpose**: Demonstrate a complete ETL pipeline

**What it demonstrates**:
- Extract data from multiple sources
- Transform and clean data
- Load data to different destinations
- Error handling and branching
- Conditional workflows

**Key Concepts**:
- **Extract**: Fetch data from APIs/databases
- **Transform**: Process and clean data
- **Load**: Store processed data
- `BranchPythonOperator`: Conditional task execution
- `TriggerRule`: Control when tasks run
- XCom for data passing between tasks

**Workflow**:
```
start → [extract_a, extract_b] → transform → decide_strategy → [load_db, load_warehouse] → generate_report → end
```

### 3. Sensor Example DAG (`03_sensor_example_dag.py`)

**Purpose**: Learn about Airflow sensors

**What it demonstrates**:
- `FileSensor`: Wait for files to appear
- `HttpSensor`: Wait for HTTP endpoints
- `TimeDeltaSensor`: Wait for time periods
- Custom sensor logic with retries

**Key Concepts**:
- **Sensors**: Wait for external conditions
- **Poke mode**: Check condition periodically
- **Timeout**: Maximum wait time
- **Retries**: Handle temporary failures

## 🔧 Airflow Components

### Web UI Features

1. **DAGs View**: See all your DAGs and their status
2. **Tree View**: Visual representation of task dependencies
3. **Graph View**: Interactive graph of your workflow
4. **Code View**: View and edit DAG code
5. **Task Instance Details**: Logs, XCom data, task details

### Key UI Actions

- **Trigger DAG**: Manually run a DAG
- **Clear**: Reset task states
- **Mark Success/Failed**: Change task status
- **View Logs**: See task execution logs
- **View XCom**: See data passed between tasks

## 📖 Learning Path

### Beginner Level
1. Start with `01_basic_dag.py`
2. Understand DAG structure and task dependencies
3. Learn about different operators
4. Practice with the Airflow UI

### Intermediate Level
1. Study `02_data_pipeline_dag.py`
2. Understand ETL concepts
3. Learn about XCom and data passing
4. Practice with branching and conditional logic

### Advanced Level
1. Explore `03_sensor_example_dag.py`
2. Understand sensors and external dependencies
3. Learn about error handling and retries
4. Practice with custom operators

## 🛠️ Common Operations

### Viewing Logs
```bash
# View scheduler logs
docker-compose logs airflow-scheduler

# View webserver logs
docker-compose logs airflow-webserver

# View specific task logs (in UI)
# Go to DAG → Task → Logs
```

### Testing DAGs
```bash
# Test DAG syntax
docker-compose exec airflow-webserver airflow dags test basic_dag_example 2024-01-01

# List DAGs
docker-compose exec airflow-webserver airflow dags list
```

### Managing DAGs
```bash
# Pause/Unpause DAG
docker-compose exec airflow-webserver airflow dags pause basic_dag_example
docker-compose exec airflow-webserver airflow dags unpause basic_dag_example

# Delete DAG
docker-compose exec airflow-webserver airflow dags delete basic_dag_example
```

## 🔍 Troubleshooting

### Common Issues

1. **DAG not appearing in UI**
   - Check DAG file syntax
   - Ensure file is in `dags/` directory
   - Restart scheduler: `docker-compose restart airflow-scheduler`

2. **Tasks failing**
   - Check task logs in UI
   - Verify Python dependencies
   - Check file permissions

3. **Docker issues**
   - Ensure Docker has enough resources
   - Check if ports are available
   - Restart Docker service

### Useful Commands

```bash
# Check Airflow status
docker-compose ps

# Restart specific service
docker-compose restart airflow-scheduler

# View real-time logs
docker-compose logs -f airflow-scheduler

# Access Airflow container
docker-compose exec airflow-webserver bash
```

## 📚 Additional Resources

- [Official Airflow Documentation](https://airflow.apache.org/docs/)
- [Airflow Concepts](https://airflow.apache.org/docs/apache-airflow/stable/concepts/index.html)
- [Airflow Tutorial](https://airflow.apache.org/docs/apache-airflow/stable/tutorial.html)
- [Airflow Operators](https://airflow.apache.org/docs/apache-airflow/stable/operators/index.html)

## 🎓 Next Steps

After completing this tutorial:

1. **Create your own DAGs** based on real use cases
2. **Explore more operators** (SQL, HTTP, Email, etc.)
3. **Learn about connections** and variables
4. **Practice with real data sources**
5. **Explore Airflow plugins** for custom functionality

## 🤝 Contributing

Feel free to:
- Add more example DAGs
- Improve documentation
- Report issues
- Suggest improvements

Happy learning! 🚀

