"""
load_dataset_to_operational_db.py
==================================
Reads ./dataset/ CSVs from /opt/dataset/ and loads them into the
normalized er_operational_db PostgreSQL database (3NF).

Run from jupyter container:
  docker exec jupyter python3 /opt/spark-jobs/load_dataset_to_operational_db.py
"""

import csv
import psycopg2
from psycopg2.extras import execute_batch
from datetime import datetime

# ── Connection ──────────────────────────────────────────────────────────────
DB_CONFIG = dict(host="postgres", port=5432, dbname="er_operational_db",
                 user="er_admin", password="er_password")

DATASET_DIR = "/opt/dataset"

# ── Date/time parsers ────────────────────────────────────────────────────────
def parse_date(s):
    """Parse MM/DD/YYYY -> date, or None."""
    if not s or s.strip() == "":
        return None
    for fmt in ("%m/%d/%Y", "%Y-%m-%d"):
        try:
            return datetime.strptime(s.strip(), fmt).date()
        except ValueError:
            continue
    return None

def parse_dt(s):
    """Parse M/D/YYYY H:MM or MM/DD/YYYY HH:MM -> datetime, or None."""
    if not s or s.strip() == "":
        return None
    for fmt in ("%m/%d/%Y %H:%M", "%Y-%m-%d %H:%M:%S", "%Y-%m-%dT%H:%M:%S"):
        try:
            return datetime.strptime(s.strip(), fmt)
        except ValueError:
            continue
    return None

def none_if_empty(s):
    return s.strip() if s and s.strip() else None

# ── CSV readers ───────────────────────────────────────────────────────────────
def read_csv(filename):
    with open(f"{DATASET_DIR}/{filename}", newline="", encoding="utf-8-sig") as f:
        return list(csv.DictReader(f))

# ── Loaders ───────────────────────────────────────────────────────────────────
def load_departments(cur, rows):
    print("Loading departments...")
    data = [(r["department_name"].strip(), r["department_type"].strip()) for r in rows]
    execute_batch(cur, """
        INSERT INTO departments (department_name, department_type)
        VALUES (%s, %s)
        ON CONFLICT (department_name) DO NOTHING
    """, data)
    cur.execute("SELECT COUNT(*) FROM departments")
    print(f"  → {cur.fetchone()[0]} departments loaded ✅")

def load_patients(cur, patients_rows):
    print("Loading patients (deduplicated by patient_id)...")
    seen = {}
    for r in patients_rows:
        pid = r["patient_id"].strip()
        if pid not in seen:
            seen[pid] = (
                pid,
                none_if_empty(r["first_name"]),
                none_if_empty(r["last_name"]),
                parse_date(r["date_of_birth"]),
                none_if_empty(r["sex"]),
                none_if_empty(r["blood_type"]),
                none_if_empty(r["insurance"]),
            )
    execute_batch(cur, """
        INSERT INTO patients (patient_id, first_name, last_name, date_of_birth,
                              sex, blood_type, insurance)
        VALUES (%s, %s, %s, %s, %s, %s, %s)
        ON CONFLICT (patient_id) DO NOTHING
    """, list(seen.values()))
    cur.execute("SELECT COUNT(*) FROM patients")
    print(f"  → {cur.fetchone()[0]} patients loaded ✅")

def load_diagnoses(cur, diag_rows):
    print("Loading diagnoses (deduplicated by ICD-10 code)...")
    seen = {}
    for r in diag_rows:
        code = r["primary_diagnosis_icd10"].strip()
        if code not in seen:
            seen[code] = (
                code,
                none_if_empty(r["diagnosis_name"]),
                none_if_empty(r["category"]),
                none_if_empty(r["primary_diagnosis_desc"]),
            )
    execute_batch(cur, """
        INSERT INTO diagnoses (icd10_code, diagnosis_name, category, description)
        VALUES (%s, %s, %s, %s)
        ON CONFLICT (icd10_code) DO NOTHING
    """, list(seen.values()))
    cur.execute("SELECT COUNT(*) FROM diagnoses")
    print(f"  → {cur.fetchone()[0]} diagnoses loaded ✅")

def load_beds(cur, beds_rows):
    print("Loading beds (deduplicated by bed_id)...")
    seen = {}
    for r in beds_rows:
        bid = r["bed_id"].strip()
        if bid not in seen:
            seen[bid] = (bid, none_if_empty(r["ed_zone"]))
    execute_batch(cur, """
        INSERT INTO beds (bed_id, ed_zone)
        VALUES (%s, %s)
        ON CONFLICT (bed_id) DO NOTHING
    """, list(seen.values()))
    cur.execute("SELECT COUNT(*) FROM beds")
    print(f"  → {cur.fetchone()[0]} beds loaded ✅")

def load_er_visits(cur, patients_rows, beds_rows, diag_rows):
    print("Loading er_visits (15,000 rows, row-aligned across CSVs)...")

    # Pre-build lookup maps for FK resolution
    cur.execute("SELECT icd10_code, diagnosis_id FROM diagnoses")
    diag_map = {row[0]: row[1] for row in cur.fetchall()}

    data = []
    for i, pr in enumerate(patients_rows):
        br = beds_rows[i] if i < len(beds_rows) else {}
        dr = diag_rows[i] if i < len(diag_rows) else {}

        icd = dr.get("primary_diagnosis_icd10", "").strip() if dr else None
        bed_id = br.get("bed_id", "").strip() if br else None
        raw_score = pr.get("satisfaction_score", "").strip()
        score = int(raw_score) if raw_score else None

        data.append((
            pr["visit_id"].strip(),
            pr["patient_id"].strip(),
            diag_map.get(icd) if icd else None,
            bed_id if bed_id else None,
            None,  # attending_staff_id (no staff CSV)
            None,  # triage_nurse_id
            int(pr["triage_acuity_esi"]),
            parse_dt(pr["arrival_time"]),
            parse_dt(pr.get("treatment_start", "")),
            parse_dt(pr.get("treatment_end", "")),
            parse_dt(pr.get("discharge_time", "")),
            none_if_empty(pr["outcome_disposition"]),
            score,
        ))

    execute_batch(cur, """
        INSERT INTO er_visits (
            visit_id, patient_id, diagnosis_id, bed_id,
            attending_staff_id, triage_nurse_id,
            triage_acuity_esi, arrival_time, treatment_start,
            treatment_end, discharge_time, outcome_disposition,
            satisfaction_score
        )
        VALUES (%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s)
        ON CONFLICT (visit_id) DO NOTHING
    """, data, page_size=500)

    cur.execute("SELECT COUNT(*) FROM er_visits")
    print(f"  → {cur.fetchone()[0]} er_visits loaded ✅")

# ── Main ─────────────────────────────────────────────────────────────────────
def main():
    print("=" * 60)
    print("Loading dataset CSVs → er_operational_db")
    print("=" * 60)

    patients_rows = read_csv("patients.csv")
    beds_rows     = read_csv("beds.csv")
    diag_rows     = read_csv("diagnosis.csv")
    dept_rows     = read_csv("departments.csv")

    print(f"  patients.csv : {len(patients_rows)} rows")
    print(f"  beds.csv     : {len(beds_rows)} rows")
    print(f"  diagnosis.csv: {len(diag_rows)} rows")
    print(f"  departments  : {len(dept_rows)} rows")

    conn = psycopg2.connect(**DB_CONFIG)
    conn.autocommit = False
    cur = conn.cursor()

    try:
        load_departments(cur, dept_rows)
        load_patients(cur, patients_rows)
        load_diagnoses(cur, diag_rows)
        load_beds(cur, beds_rows)
        load_er_visits(cur, patients_rows, beds_rows, diag_rows)
        conn.commit()
        print()
        print("✅ All data loaded into er_operational_db successfully!")
    except Exception as e:
        conn.rollback()
        print(f"❌ Error: {e}")
        raise
    finally:
        cur.close()
        conn.close()

if __name__ == "__main__":
    main()
