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

## 6. Team and contributions

| Team member | Role and contribution |
| --- | --- |
| [Mohamed Ibrahim](https://www.linkedin.com/in/mohamed-ibrahim226/) | Batch Data Engineer. Worked on the PySpark batch pipeline and warehouse loading. |
| [Ahmed Badawy](https://www.linkedin.com/in/ahmed-badawy-45060431b/) | Data Orchestration Engineer. Worked on Airflow scheduling and orchestration for the batch pipeline. |
| [Razan Yasser](https://www.linkedin.com/in/razan-yasser-92021a21b/) | Streaming Data Engineer. Worked on the simulated event workflow. |
| [Fatma Tarek](https://www.linkedin.com/in/fatma-tarek1/) | BI & Visualization Developer. Worked on Grafana dashboards and visualizations. |

<details>
<summary>Warehouse data dictionary and repository structure</summary>

### Warehouse data dictionary

The warehouse uses a star schema with four dimensions, a visit fact table, and a linked vitals fact table. Each row in `fact_er_visit` represents one emergency room visit.

#### Dimension tables

##### 1. `dim_patient`

Stores patient demographic and insurance information.

| Column | Data Type | Hint | Example |
|---|---|---|---|
| `patient_key` | SERIAL | Auto-generated surrogate primary key. | 1 |
| `patient_id` | VARCHAR(50) | Unique patient identifier from the source system. | PAT-1001 |
| `first_name` | VARCHAR(100) | Patient's first name. | Ahmed |
| `last_name` | VARCHAR(100) | Patient's last name. | Hassan |
| `date_of_birth` | DATE | Patient's birth date. | 1998-05-15 |
| `gender` | VARCHAR(20) | Recorded patient gender. | Male |
| `blood_type` | VARCHAR(10) | Patient's blood group. | A+ |
| `insurance` | VARCHAR(100) | Patient's insurance provider or coverage type. | Private Insurance |
| `created_at` | TIMESTAMP | Record creation timestamp; defaults to the current timestamp. | 2026-11-28 10:30:00 |

##### 2. `dim_time`

Stores date and time attributes for temporal analysis of ER visits.

| Column | Data Type | Hint | Example |
|---|---|---|---|
| `time_key` | SERIAL | Auto-generated surrogate primary key. | 105 |
| `full_datetime` | TIMESTAMP | Complete date and time. | 2026-11-28 14:35:00 |
| `date` | DATE | Calendar date without time. | 2026-11-28 |
| `year` | INT | Calendar year. | 2026 |
| `quarter` | INT | Quarter of the year (1–4). | 4 |
| `month` | INT | Month of the year (1–12). | 11 |
| `day` | INT | Day of the month. | 28 |
| `hour` | INT | Hour of the day (0–23). | 14 |
| `day_of_week` | VARCHAR(15) | Name of the weekday. | Saturday |
| `is_weekend` | BOOLEAN | Indicates whether the date falls on a weekend, according to the project's calendar. | TRUE |

##### 3. `dim_diagnosis`

Stores medical diagnosis codes, names, and categories.

| Column | Data Type | Hint | Example |
|---|---|---|---|
| `diagnosis_key` | SERIAL | Auto-generated surrogate primary key. | 15 |
| `diagnosis_id` | INT | Unique identifier from the operational database used for lookup, deduplication, and UPSERT operations. | 105 |
| `diagnosis_code` | VARCHAR(20) | Unique diagnosis code, such as an ICD-10 code. | J45 |
| `diagnosis_name` | VARCHAR(255) | Name of the medical diagnosis. | Asthma |
| `category` | VARCHAR(100) | Medical classification of the diagnosis. | Respiratory Diseases |

##### 4. `dim_department`

Stores information about medical departments associated with ER visits.

| Column | Data Type | Hint | Example |
|---|---|---|---|
| `department_key` | SERIAL | Auto-generated surrogate primary key. | 1 |
| `department_id` | INT | Unique operational department identifier. | 10 |
| `department_name` | VARCHAR(100) | Unique department name. | Cardiology |
| `department_type` | VARCHAR(50) | Department classification or service type. | Specialty |

#### Fact tables

##### 5. `fact_er_visit`

Stores ER visits, operational metrics, and visit outcomes.

**Grain:** One row per emergency room visit.

| Column | Data Type | Hint | Example |
|---|---|---|---|
| `visit_key` | SERIAL | Auto-generated surrogate primary key for each visit record. | 1001 |
| `visit_id` | VARCHAR(50) | Unique business key from the source system used for deduplication and UPSERT operations. | ED-2025-000001 |
| `patient_key` | INT | Foreign key referencing `dim_patient`. | 1 |
| `arrival_time_key` | INT | Foreign key referencing `dim_time` for patient arrival. | 105 |
| `diagnosis_key` | INT | Foreign key referencing `dim_diagnosis`. | 15 |
| `department_key` | INT | Foreign key referencing `dim_department`. | 1 |
| `triage_level` | INT | Patient acuity or urgency level, ranging from 1 to 5. | 2 |
| `wait_time_minutes` | INT | Time spent waiting before treatment begins, in minutes. | 30 |
| `treatment_duration_minutes` | INT | Duration of treatment, in minutes. | 60 |
| `total_los_minutes` | INT | Total length of stay from arrival to ER departure, in minutes. | 120 |
| `disposition` | VARCHAR(50) | Final outcome of the ER visit. | Discharged |
| `satisfaction_score` | DECIMAL(3,1) | Patient satisfaction rating, ranging from 1 to 5. | 4.5 |
| `source_system` | VARCHAR(20) | Ingestion source. The schema defaults to `batch`. | batch |

**Constraints:**
- `visit_key`: PRIMARY KEY.
- `visit_id`: UNIQUE NOT NULL.

**Loading strategy.** The batch job appends visit IDs that are absent from the warehouse. The streaming job is designed to insert new visits and update existing visits by `visit_id`.

##### 6. `fact_er_vitals`

Stores a single set of recorded vital signs, door-to-triage time, and a generated critical-vitals flag. A unique `visit_id` links the record to `fact_er_visit`. See the [warehouse schema](postgres/init/01_create_star_schema.sql) for column definitions.

> All example values are illustrative. Metric definitions, triage levels, satisfaction scales, and weekend rules should follow the project's agreed business rules.

### Repository structure

```text
./
├── docker-compose.yml            # Runs the local service stack
├── Dockerfile.spark              # Spark runtime, Kafka connector, and PostgreSQL JDBC
├── Dockerfile.airflow            # Airflow runtime and pipeline providers
├── requirements.spark.txt        # Packages inside Spark's /opt/venv
├── requirements.airflow.txt      # Packages inside Airflow
├── requirements.txt              # Packages for local Windows .venv (IDE & CLI)
├── .env                          # Ports, memory caps, credentials
├── START_TOOLS.bat               # Builds & starts all services in Docker
├── STOP_TOOLS.bat                # Stops all containers
├── SETUP_VENV.bat                # Creates & activates local Windows .venv
├── airflow/
│   ├── dags/                     # Drop your Airflow DAGs here → /opt/airflow/dags
│   ├── logs/                     # Airflow task logs
│   └── plugins/                  # Airflow plugins
├── spark/
│   ├── jobs/                     # Drop batch PySpark scripts here → /opt/spark-jobs
│   └── streaming/                # Drop Spark Streaming scripts here → /opt/spark-streaming
├── data/
│   ├── bronze/                   # Bronze Layer — Raw Parquet files
│   └── silver/                   # Silver Layer — Cleaned Parquet files
├── postgres/
│   └── init/                     # SQL init scripts (run on first startup)
│       └── 01_create_star_schema.sql
├── grafana/
│   └── provisioning/
│       └── datasources/
│           └── postgres.yml      # Auto-provisions PostgreSQL datasource
├── d.generator/
│   └── faker_backup.py           # Sample-data generator
└── dataset/                      # Sample CSV datasets
```

</details>
