-- =====================================================================
-- Idempotent migration for existing er_data_warehouse volumes
-- Adds streaming vitals table, source_system tracking, dim_time uniqueness,
-- and analytical views for Grafana.
-- =====================================================================

-- 1. Ensure dim_time has no duplicate full_datetime values and add unique index
WITH ranked_times AS (
    SELECT
        time_key,
        full_datetime,
        MIN(time_key) OVER (PARTITION BY full_datetime) AS keep_key
    FROM dim_time
)
UPDATE fact_er_visit f
SET arrival_time_key = rt.keep_key
FROM ranked_times rt
WHERE f.arrival_time_key = rt.time_key
  AND rt.time_key <> rt.keep_key;

DELETE FROM dim_time dt
USING (
    SELECT time_key, MIN(time_key) OVER (PARTITION BY full_datetime) AS keep_key
    FROM dim_time
) rt
WHERE dt.time_key = rt.time_key
  AND rt.time_key <> rt.keep_key;

CREATE UNIQUE INDEX IF NOT EXISTS uq_dim_time_full_datetime ON dim_time(full_datetime);

-- 2. Track batch vs streaming source on fact_er_visit and keep optional operational IDs on dims
ALTER TABLE dim_diagnosis
    ADD COLUMN IF NOT EXISTS diagnosis_id INT UNIQUE;

ALTER TABLE dim_department
    ADD COLUMN IF NOT EXISTS department_id INT UNIQUE;

ALTER TABLE fact_er_visit
    ADD COLUMN IF NOT EXISTS source_system VARCHAR(20) NOT NULL DEFAULT 'batch';

UPDATE fact_er_visit
SET source_system = 'streaming'
WHERE visit_id LIKE 'STRM-%' AND source_system <> 'streaming';

CREATE INDEX IF NOT EXISTS idx_fact_source_system ON fact_er_visit(source_system);

-- 3. Create fact_er_vitals table for streaming telemetry & clinical alerts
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

CREATE INDEX IF NOT EXISTS idx_vitals_recorded_at ON fact_er_vitals(recorded_at);
CREATE INDEX IF NOT EXISTS idx_vitals_critical    ON fact_er_vitals(is_critical);

-- 4. Analytical views for Grafana dashboards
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
