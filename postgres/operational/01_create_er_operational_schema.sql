-- =====================================================================
-- er_operational_db — Normalized 3NF Schema (Operational Source System)
-- Run this inside er_operational_db after creating the database.
-- =====================================================================

-- 1. DEPARTMENTS (lookup / dimension)
CREATE TABLE IF NOT EXISTS departments (
    department_id   SERIAL       PRIMARY KEY,
    department_name VARCHAR(100) UNIQUE NOT NULL,
    department_type VARCHAR(100) NOT NULL
);

-- 2. PATIENTS (master — 1 row per unique patient)
CREATE TABLE IF NOT EXISTS patients (
    patient_id    VARCHAR(50) PRIMARY KEY,
    first_name    VARCHAR(100) NOT NULL,
    last_name     VARCHAR(100) NOT NULL,
    date_of_birth DATE         NOT NULL,
    sex           VARCHAR(10)  NOT NULL CHECK (sex IN ('M', 'F', 'Other')),
    blood_type    VARCHAR(5)   CHECK (blood_type IN ('A+','A-','B+','B-','AB+','AB-','O+','O-')),
    insurance          VARCHAR(100),
    created_at         TIMESTAMP    NOT NULL DEFAULT CURRENT_TIMESTAMP
);

-- 3. DIAGNOSES (ICD-10 catalog — 28 unique codes)
CREATE TABLE IF NOT EXISTS diagnoses (
    diagnosis_id   SERIAL       PRIMARY KEY,
    icd10_code     VARCHAR(20)  UNIQUE NOT NULL,
    diagnosis_name VARCHAR(255) NOT NULL,
    category       VARCHAR(100) NOT NULL,
    description    TEXT
);

-- 4. BEDS (physical bed inventory — 58 unique beds)
CREATE TABLE IF NOT EXISTS beds (
    bed_id        VARCHAR(20)  PRIMARY KEY,
    ed_zone       VARCHAR(100) NOT NULL,
    department_id INT REFERENCES departments(department_id) ON DELETE SET NULL
);

-- 5. STAFF (clinical staff directory — initially empty, seeded manually)
CREATE TABLE IF NOT EXISTS staff (
    staff_id       SERIAL       PRIMARY KEY,
    first_name     VARCHAR(100) NOT NULL,
    last_name      VARCHAR(100) NOT NULL,
    role           VARCHAR(50)  NOT NULL CHECK (role IN ('Physician','Nurse','Specialist','Technician','Admin')),
    specialization VARCHAR(100),
    department_id  INT REFERENCES departments(department_id) ON DELETE SET NULL,
    is_active      BOOLEAN      NOT NULL DEFAULT TRUE,
    hire_date      DATE
);

-- 6. ER_VISITS (fact / transaction table — 15,000 visit events)
CREATE TABLE IF NOT EXISTS er_visits (
    visit_id              VARCHAR(50) PRIMARY KEY,
    patient_id            VARCHAR(50) NOT NULL,
    diagnosis_id          INT,
    bed_id                VARCHAR(20),
    attending_staff_id    INT,
    triage_nurse_id       INT,
    triage_acuity_esi     INT         NOT NULL CHECK (triage_acuity_esi BETWEEN 1 AND 5),
    arrival_time          TIMESTAMP   NOT NULL,
    treatment_start       TIMESTAMP,
    treatment_end         TIMESTAMP,
    discharge_time        TIMESTAMP,
    outcome_disposition   VARCHAR(100),
    satisfaction_score    SMALLINT CHECK (satisfaction_score BETWEEN 1 AND 5),

    -- 3NF: computed columns derived from raw timestamps (no update anomalies)
    waiting_time_min INT GENERATED ALWAYS AS (
        CASE
            WHEN treatment_start IS NOT NULL
            THEN (EXTRACT(EPOCH FROM (treatment_start - arrival_time)) / 60)::INT
        END
    ) STORED,

    treatment_duration_min INT GENERATED ALWAYS AS (
        CASE
            WHEN treatment_start IS NOT NULL AND treatment_end IS NOT NULL
            THEN (EXTRACT(EPOCH FROM (treatment_end - treatment_start)) / 60)::INT
        END
    ) STORED,

    length_of_stay_min INT GENERATED ALWAYS AS (
        CASE
            WHEN discharge_time IS NOT NULL
            THEN (EXTRACT(EPOCH FROM (discharge_time - arrival_time)) / 60)::INT
        END
    ) STORED,

    CONSTRAINT fk_er_visits_patient
        FOREIGN KEY (patient_id) REFERENCES patients(patient_id)
        ON UPDATE CASCADE ON DELETE RESTRICT,

    CONSTRAINT fk_er_visits_diagnosis
        FOREIGN KEY (diagnosis_id) REFERENCES diagnoses(diagnosis_id)
        ON UPDATE CASCADE ON DELETE SET NULL,

    CONSTRAINT fk_er_visits_bed
        FOREIGN KEY (bed_id) REFERENCES beds(bed_id)
        ON UPDATE CASCADE ON DELETE SET NULL,

    CONSTRAINT fk_er_visits_attending_staff
        FOREIGN KEY (attending_staff_id) REFERENCES staff(staff_id)
        ON UPDATE CASCADE ON DELETE SET NULL,

    CONSTRAINT fk_er_visits_triage_nurse
        FOREIGN KEY (triage_nurse_id) REFERENCES staff(staff_id)
        ON UPDATE CASCADE ON DELETE SET NULL,

    CONSTRAINT chk_treatment_after_arrival
        CHECK (treatment_start IS NULL OR treatment_start >= arrival_time),
    CONSTRAINT chk_treatment_end_after_start
        CHECK (treatment_end IS NULL OR treatment_end >= treatment_start),
    CONSTRAINT chk_discharge_after_arrival
        CHECK (discharge_time IS NULL OR discharge_time >= arrival_time)
);

-- =====================================================================
-- INDEXES
-- =====================================================================
CREATE INDEX IF NOT EXISTS idx_er_visits_patient_id         ON er_visits(patient_id);
CREATE INDEX IF NOT EXISTS idx_er_visits_diagnosis_id       ON er_visits(diagnosis_id);
CREATE INDEX IF NOT EXISTS idx_er_visits_bed_id             ON er_visits(bed_id);
CREATE INDEX IF NOT EXISTS idx_er_visits_attending_staff_id ON er_visits(attending_staff_id);
CREATE INDEX IF NOT EXISTS idx_er_visits_arrival_time       ON er_visits(arrival_time);
CREATE INDEX IF NOT EXISTS idx_er_visits_triage_esi         ON er_visits(triage_acuity_esi);
CREATE INDEX IF NOT EXISTS idx_patients_name               ON patients(last_name, first_name);
CREATE INDEX IF NOT EXISTS idx_beds_zone                   ON beds(ed_zone);
