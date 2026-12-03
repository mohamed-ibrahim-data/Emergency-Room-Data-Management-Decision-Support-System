-- =====================================================================
-- Star Schema for Emergency Room Data Warehouse (Gold Layer)
-- Runs once on first PostgreSQL startup via docker-entrypoint-initdb.d
-- =====================================================================

-- Create a separate database for Airflow metadata
SELECT 'CREATE DATABASE airflow' WHERE NOT EXISTS (SELECT FROM pg_database WHERE datname = 'airflow')\gexec

-- ===== DIMENSION TABLES =====

CREATE TABLE IF NOT EXISTS dim_patient (
    patient_key   SERIAL PRIMARY KEY,
    patient_id    VARCHAR(50) UNIQUE NOT NULL,
    first_name    VARCHAR(100),
    last_name     VARCHAR(100),
    date_of_birth DATE,
    gender        VARCHAR(20),
    blood_type    VARCHAR(10),
    insurance     VARCHAR(100),
    created_at    TIMESTAMP DEFAULT CURRENT_TIMESTAMP
);

CREATE TABLE IF NOT EXISTS dim_time (
    time_key      SERIAL PRIMARY KEY,
    full_datetime TIMESTAMP UNIQUE NOT NULL,
    date          DATE,
    year          INT,
    quarter       INT,
    month         INT,
    day           INT,
    hour          INT,
    day_of_week   VARCHAR(15),
    is_weekend    BOOLEAN
);

CREATE TABLE IF NOT EXISTS dim_diagnosis (
    diagnosis_key  SERIAL PRIMARY KEY,
    diagnosis_id   INT UNIQUE,
    diagnosis_code VARCHAR(20) UNIQUE,
    diagnosis_name VARCHAR(255),
    category       VARCHAR(100)
);

CREATE TABLE IF NOT EXISTS dim_department (
    department_key  SERIAL PRIMARY KEY,
    department_id   INT UNIQUE,
    department_name VARCHAR(100) UNIQUE,
    department_type VARCHAR(50)
);

-- ===== FACT TABLES =====

CREATE TABLE IF NOT EXISTS fact_er_visit (
    visit_key                  SERIAL PRIMARY KEY,
    visit_id                   VARCHAR(50) UNIQUE NOT NULL,
    patient_key                INT REFERENCES dim_patient(patient_key),
    arrival_time_key           INT REFERENCES dim_time(time_key),
    diagnosis_key              INT REFERENCES dim_diagnosis(diagnosis_key),
    department_key             INT REFERENCES dim_department(department_key),
    triage_level               INT CHECK (triage_level BETWEEN 1 AND 5),
    wait_time_minutes          INT CHECK (wait_time_minutes >= 0),
    treatment_duration_minutes INT CHECK (treatment_duration_minutes >= 0),
    total_los_minutes          INT CHECK (total_los_minutes >= 0),
    disposition                VARCHAR(50),
    satisfaction_score         DECIMAL(3,1) CHECK (satisfaction_score BETWEEN 1 AND 5),
    source_system              VARCHAR(20) NOT NULL DEFAULT 'batch'
);

CREATE TABLE IF NOT EXISTS fact_er_vitals (
    vital_key          SERIAL PRIMARY KEY,
    visit_id           VARCHAR(50) UNIQUE NOT NULL REFERENCES fact_er_visit(visit_id) ON DELETE CASCADE,
    patient_key        INT REFERENCES dim_patient(patient_key),
    recorded_at        TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP,
    heart_rate         INT,
    resp_rate          INT,
    spo2               INT,
    systolic_bp        INT,
    temperature_c      DECIMAL(4,1),
    glucose_mgdl       INT,
    door_to_triage_min INT,
    is_critical        BOOLEAN GENERATED ALWAYS AS (
        (spo2 IS NOT NULL AND spo2 < 90)
        OR (heart_rate IS NOT NULL AND (heart_rate > 120 OR heart_rate < 50))
        OR (systolic_bp IS NOT NULL AND (systolic_bp < 90 OR systolic_bp > 180))
        OR (temperature_c IS NOT NULL AND (temperature_c >= 39.0 OR temperature_c < 35.5))
        OR (resp_rate IS NOT NULL AND resp_rate > 28)
    ) STORED
);

-- ===== INDEXES for common analytical queries =====
CREATE INDEX IF NOT EXISTS idx_fact_patient       ON fact_er_visit(patient_key);
CREATE INDEX IF NOT EXISTS idx_fact_arrival       ON fact_er_visit(arrival_time_key);
CREATE INDEX IF NOT EXISTS idx_fact_diagnosis     ON fact_er_visit(diagnosis_key);
CREATE INDEX IF NOT EXISTS idx_fact_department    ON fact_er_visit(department_key);
CREATE INDEX IF NOT EXISTS idx_fact_source_system ON fact_er_visit(source_system);
CREATE INDEX IF NOT EXISTS idx_vitals_recorded_at ON fact_er_vitals(recorded_at);
CREATE INDEX IF NOT EXISTS idx_vitals_critical    ON fact_er_vitals(is_critical);

-- ===== ANALYTICAL VIEWS for Grafana =====
CREATE OR REPLACE VIEW vw_er_visits_analytics AS
SELECT
    f.visit_key,
    f.visit_id,
    f.source_system,
    f.triage_level,
    f.wait_time_minutes,
    f.treatment_duration_minutes,
    f.total_los_minutes,
    f.disposition,
    f.satisfaction_score,
    p.patient_id,
    p.first_name,
    p.last_name,
    p.gender,
    p.blood_type,
    p.insurance,
    DATE_PART('year', AGE(COALESCE(t.date, CURRENT_DATE), p.date_of_birth))::INT AS age_years,
    t.full_datetime AS arrival_datetime,
    t.date          AS arrival_date,
    t.year          AS arrival_year,
    t.quarter       AS arrival_quarter,
    t.month         AS arrival_month,
    t.hour          AS arrival_hour,
    t.day_of_week,
    t.is_weekend,
    d.diagnosis_code,
    d.diagnosis_name,
    d.category      AS diagnosis_category,
    dep.department_name,
    dep.department_type,
    v.recorded_at   AS vitals_recorded_at,
    v.heart_rate,
    v.resp_rate,
    v.spo2,
    v.systolic_bp,
    v.temperature_c,
    v.glucose_mgdl,
    v.door_to_triage_min,
    COALESCE(v.is_critical, FALSE) AS is_critical_vitals
FROM fact_er_visit f
LEFT JOIN dim_patient    p   ON f.patient_key      = p.patient_key
LEFT JOIN dim_time       t   ON f.arrival_time_key = t.time_key
LEFT JOIN dim_diagnosis  d   ON f.diagnosis_key    = d.diagnosis_key
LEFT JOIN dim_department dep ON f.department_key   = dep.department_key
LEFT JOIN fact_er_vitals v   ON f.visit_id         = v.visit_id;

CREATE OR REPLACE VIEW vw_er_live_alerts AS
SELECT
    visit_id,
    patient_id,
    first_name || ' ' || last_name AS patient_name,
    age_years,
    gender,
    department_name,
    diagnosis_name,
    triage_level,
    disposition,
    heart_rate,
    resp_rate,
    spo2,
    systolic_bp,
    temperature_c,
    glucose_mgdl,
    wait_time_minutes,
    is_critical_vitals,
    COALESCE(vitals_recorded_at, arrival_datetime) AS event_time
FROM vw_er_visits_analytics
WHERE source_system = 'streaming'
  AND (is_critical_vitals = TRUE OR triage_level = 1)
ORDER BY COALESCE(vitals_recorded_at, arrival_datetime) DESC;
