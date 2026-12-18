# MovieLens Real-Time Data Engineering Platform

## 1. Project Overview

This project aims to build a real-time data engineering platform using the MovieLens dataset.

The platform collects movie ratings, processes streaming data, stores information in a data lakehouse, and provides visualizations to analyze movie ratings and user activity.

The project uses modern Big Data technologies to demonstrate a complete data engineering pipeline.

## 2. Technologies Used

| Technology | Purpose |
|---|---|
| Python | Data producer and application scripts |
| Apache Kafka | Real-time data ingestion and messaging |
| Apache Spark | Real-time data processing and analysis |
| Apache Hudi | Lakehouse storage and data management |
| Apache Airflow | Workflow orchestration |
| Docker | Containerization and service management |
| Power BI / Dashboard | Data visualization |

## 3. Project Architecture

The planned data pipeline follows these steps:

1. **Data Source:** MovieLens dataset containing movies, ratings, tags and links.
2. **Data Ingestion:** Python producer reads ratings and sends messages to Kafka.
3. **Stream Processing:** Apache Spark consumes Kafka messages and performs real-time analysis.
4. **Lakehouse Storage:** Apache Hudi stores processed data.
5. **Workflow Orchestration:** Apache Airflow manages and schedules pipeline tasks.
6. **Visualization:** A dashboard displays statistics and analysis results.

## 4. Repository Structure

```text
ADIA-06/
│
├── data/
│   ├── movies.csv
│   ├── ratings.csv
│   ├── tags.csv
│   ├── links.csv
│   └── README.txt
│
├── docker/
│   ├── docker-compose.yml
│   └── docker-compose-backup.yml
│
├── producer/
│   └── producer.py
│
├── spark/
│   ├── spark_analysis.py
│   └── spark_streaming.py
│
├── etudiant4_airflow_dashboard/   # Airflow (DAG) + dashboard Streamlit + docker-compose
│
├── lakehouse/                     # tables Hudi et export dashboard (généré)
├── reports/                       # rapports qualité, alertes (généré)
│
└── README.md
```

## 5. Prerequisites

Before running the project, install:

- Docker Desktop
- Python 3
- Git
- Visual Studio Code (recommended)

Make sure Docker Desktop is running.

## 6. Installation and Setup

### Step 1: Clone the repository

```bash
git clone https://github.com/Saidarabya/movielens-real-time-data-engineering.git
```

Navigate to the project directory:

```bash
cd movielens-real-time-data-engineering
```

### Step 2: Start Kafka and Spark

Run the following command from the project root:

```bash
docker compose -f docker/docker-compose.yml up -d
```

Check running containers:

```bash
docker ps
```

### Step 3: Install Python dependency

```bash
pip install kafka-python
```

### Step 4: Start the Kafka producer

```bash
python producer/producer.py
```

The producer reads the MovieLens ratings dataset and sends rating messages to the Kafka topic:

```text
movie-ratings
```

### Step 5: Monitor Spark

Open the following addresses in your browser:

- Spark Master UI: http://localhost:8080
- Spark Worker UI: http://localhost:8081

The Spark application processes incoming Kafka


## 7. Orchestration et tableau de bord (Étudiant 4)

Voir [`etudiant4_airflow_dashboard/README.md`](etudiant4_airflow_dashboard/README.md) : DAG Airflow quotidien
(Silver → ALS → Gold → qualité → export), dashboard Streamlit (http://localhost:8501) et `docker compose up --build -d`.
