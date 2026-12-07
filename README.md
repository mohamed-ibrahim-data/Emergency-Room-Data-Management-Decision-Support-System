# Emergency Room Data Management and Decision Support System

## 1. Project overview

This DEPI project gives emergency room managers, shift leads, and operations analysts a shared view of patient flow. It combines historical visit records and simulated new events in a PostgreSQL data warehouse. Grafana dashboards help teams review arrival patterns, waiting times, triage levels, and visit outcomes.

## 2. Problem

Arrival times, triage assessments, treatment timestamps, diagnoses, and outcomes are stored across separate records. Without linking them by visit, ER teams have difficulty identifying peak arrival hours, comparing waiting times across triage levels or departments, and reviewing the highest-acuity cases as new visits arrive.

## 3. Solution

```mermaid
flowchart LR
    A[Historical CSVs] --> B[Operational PostgreSQL]
    B --> C[Airflow and Spark batch ETL]
    C --> G[PostgreSQL data warehouse]
    D[Simulated visits and vital signs] --> E[Apache Kafka]
    E --> F[Spark Structured Streaming]
    F --> G
    G --> H[Grafana dashboards]
```

- **Historical processing.** A [CSV loader](spark/jobs/load_dataset_to_operational_db.py) populates the operational database. [Airflow](airflow/dags/er_pipeline_dag.py) schedules Spark jobs that extract raw records to Bronze Parquet, clean and standardize them in Silver, and load the Gold warehouse tables.
- **Simulated streaming.** A [Python producer](spark/streaming/er_kafka_producer.py) publishes simulated visits and vital signs to Kafka. The [streaming job](spark/streaming/er_streaming_to_dw.py) processes the events in micro-batches for warehouse ingestion.
- **Decision support.** The [warehouse schema](postgres/init/01_create_star_schema.sql) uses one row per visit and links it to patient, arrival time, diagnosis, and department dimensions. Grafana uses these records for historical analysis and recent-visit monitoring. [Docker Compose](docker-compose.yml) manages the local services.

![ER system architecture]
(ER%20System%20Architecture.png)

## 4. Output results

### Historical sample results

The [sample visit file](dataset/patients.csv) covers arrivals from **1 January through 16 March 2025**. The results below were calculated from those records.

| Measure | Result |
| --- | ---: |
| Unique ER visits | 15,000 |
| Average wait from arrival to treatment start | 43.7 minutes |
| Average treatment duration | 176.9 minutes |
| Average length of stay | 220.6 minutes |
| Busiest arrival hour | 12:00–12:59, with 992 visits |
| Hospital or ICU admissions | 5,384 visits (35.9%) |

### Pipeline verification

The **6 December 2026** Airflow run extracted **15,000 visit records** and completed the transformation and warehouse-load stages. The Gold task recorded **zero new visit inserts** on that run.

On a fresh deployment, the streaming writer and several dashboard queries still need to be aligned with the packaged warehouse column names before an end-to-end streaming test.

## 5. Demo and documentation

The Grafana snapshots show the dashboards at the time they were captured. Use Executive Analytics to review historical demand and outcomes, and the Operations Monitor to see how recent visits and high-acuity cases are presented.

| Dashboard | What it shows | Demo |
| --- | --- | --- |
| Executive Analytics | Visit counts, peak arrival hours, waiting and treatment times, length of stay, and admission rates. | [Executive Analytics snapshot](https://snapshots.raintank.io/dashboard/snapshot/rfSAEPA7hpssnqcopbWFBg2XxAQSSllM) |
| ER Live Operations & Streaming Monitor | Recent visits, arrival trends, visit volumes by department, and an ESI 1 case feed for the highest triage urgency. | [ER Live Operations snapshot](https://snapshots.raintank.io/dashboard/snapshot/2owIUGgHwawuMqWe4PTh7VHSw6Wqzf8M) |

### Repository documentation

- **Local environment.** [Docker Compose](docker-compose.yml) defines the services, and [START_TOOLS.bat](START_TOOLS.bat) starts the stack on Windows.
- **Data model.** See the [operational database schema](postgres/operational/01_create_er_operational_schema.sql), the [warehouse schema](postgres/init/01_create_star_schema.sql), and the expandable data dictionary below.
- **Dashboard configuration.** See the panel definitions and SQL in the [Executive Analytics configuration](grafana/provisioning/dashboards/json/er_executive_dw.json) and the [ER Live Operations configuration](grafana/provisioning/dashboards/json/er_realtime_streaming.json).

## 7. Folder structure

Key folders and entry points for running the stack, processing ER data, and opening the dashboards.

```text
.
├── airflow/
│   ├── dags/
│   │   └── er_pipeline_dag.py                    # Schedules the batch pipeline
│   └── logs/                                    # Airflow task logs
├── d.generator/
│   └── faker_backup.py                          # Historical sample data generator
├── data/
│   ├── bronze/                                  # Raw Parquet extracts
│   └── silver/                                  # Cleaned Parquet data
├── dataset/                                     # Input CSVs
│   ├── patients.csv                             # Patient and visit records
│   ├── beds.csv                                 # Beds and ER zones
│   ├── departments.csv                          # Department reference data
│   └── diagnosis.csv                            # Diagnosis reference data
├── grafana/
│   └── provisioning/
│       ├── dashboards/
│       │   ├── dashboards.yml                   # Dashboard provisioning settings
│       │   └── json/
│       │       ├── er_executive_dw.json         # Executive Analytics dashboard
│       │       └── er_realtime_streaming.json   # ER Live Operations dashboard
│       └── datasources/
│           └── postgres.yml                     # PostgreSQL data source
├── local_python_libs/                           # Local Python environment and dependency checks
├── notebooks/
│   └── 00_test_spark_cluster.ipynb               # Spark cluster check
├── postgres/
│   ├── init/
│   │   ├── 01_create_star_schema.sql            # Warehouse tables and views
│   │   └── 02_migrate_streaming_vitals.sql      # Streaming vitals migration
│   └── operational/
│       └── 01_create_er_operational_schema.sql  # Operational database tables
├── spark/
│   ├── jobs/
│   │   ├── load_dataset_to_operational_db.py    # Loads the sample CSVs
│   │   ├── bronze.py                            # Extracts operational data
│   │   ├── silver.py                            # Cleans and standardizes records
│   │   └── gold.py                              # Loads visit facts and dimensions
│   └── streaming/
│       ├── er_kafka_producer.py                  # Publishes simulated visits
│       └── er_streaming_to_dw.py                # Streaming warehouse loader
├── .env                                         # Local service settings
├── docker-compose.yml                           # Local service configuration
├── Dockerfile.airflow                           # Airflow image
├── Dockerfile.spark                             # Spark image
├── requirements.airflow.txt                     # Airflow dependencies
├── requirements.spark.txt                       # Spark dependencies
├── requirements.txt                             # Local Python dependencies
├── SETUP_VENV.bat                               # Prepares the local Python environment
├── START_TOOLS.bat                              # Starts the Docker services
├── STOP_TOOLS.bat                               # Stops the Docker services
└── README.md                                    # Project overview and reference
```

## 6. Team and contributions

| Team member | Role and contribution |
| --- | --- |
| [Mohamed Ibrahim](https://www.linkedin.com/in/mohamed-ibrahim226/) | Batch Data Engineer. Worked on the PySpark batch pipeline and warehouse loading(Team leader). |
| [Ahmed Badawy](https://www.linkedin.com/in/ahmed-badawy-45060431b/) | Data Orchestration Engineer. Worked on Airflow scheduling and orchestration for the batch pipeline. |
| [Razan Yasser](https://www.linkedin.com/in/razan-yasser-92021a21b/) | Streaming Data Engineer. Worked on the simulated event workflow. |
| [Fatma Tarek](https://www.linkedin.com/in/fatma-tarek1/) | BI & Visualization Developer. Worked on Grafana dashboards and visualizations. |

