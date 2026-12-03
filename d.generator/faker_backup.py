import random
from datetime import timedelta

import pandas as pd
from faker import Faker

faker = Faker()
faker.seed_instance(42)   # makes Faker output reproducible
random.seed(42)           # makes random.* output reproducible

N_PATIENTS = 1000
FMT = "%Y-%m-%d %H:%M:%S"

ESI_LEVELS = {1: "1 - Resuscitation", 2: "2 - Emergent", 3: "3 - Urgent",
4: "4 - Less urgent", 5: "5 - Non-urgent"}
ESI_WEIGHTS = {1: 3, 2: 15, 3: 42, 4: 30, 5: 10}

# Same complaint may appear at several levels on purpose (prevents complaint -> ESI memorizing)
ESI_COMPLAINTS = {
    1: {"Respiratory distress": 4, "Anaphylaxis": 2, "Sepsis symptoms": 3, "Drug overdose": 3,
        "Loss of consciousness": 3, "Seizure": 2, "Altered mental status": 3,
        "Chest pain": 2, "Postpartum hemorrhage": 1},
    2: {"Chest pain": 10, "Shortness of breath": 8, "Altered mental status": 5, "Syncope": 4,
        "Seizure": 3, "Focal weakness": 3, "Facial droop": 2, "Hematemesis": 2,
        "Suicidal ideation": 4, "Sepsis symptoms": 3, "Hypoglycemia": 2, "Head injury": 3,
        "Abdominal pain": 5, "Fever": 3, "Hypertensive urgency": 2, "Hypothermia": 1,
        "Palpitations": 2, "Postpartum hemorrhage": 1, "Fall": 2},
    3: {"Abdominal pain": 14, "Chest pain": 6, "Shortness of breath": 5, "Fever": 7,
        "Headache": 6, "Vomiting": 5, "Diarrhea": 3, "Dizziness": 4, "Flank pain": 4,
        "Fracture": 4, "Extremity injury": 5, "Cellulitis": 3, "Dehydration": 3,
        "Hyperglycemia": 2, "Palpitations": 2, "Pelvic pain": 3, "Vaginal bleeding": 2,
        "Cough": 3, "Back pain": 3, "Fall": 4, "Syncope": 2},
    4: {"Back pain": 8, "Sore throat": 7, "Ear pain (Otalgia)": 5, "Laceration": 6,
        "Sprain": 7, "Dysuria": 6, "Rash": 5, "Cough": 5, "Dental pain": 4, "Headache": 3,
        "Vomiting": 3, "Urinary frequency": 1, "Insect bite": 2, "Fall": 3},
    5: {"Sore throat": 3, "Rash": 4, "Nasal congestion": 3, "Dental pain": 2,
        "Insect bite": 1, "Skin lesion": 2, "Medication refill": 3, "Suture removal": 2,
        "Constipation": 2},
}

FEMALE_ONLY = {"Vaginal bleeding", "Pelvic pain", "Postpartum hemorrhage"}

# ---- age-dependent complaint likelihood (multipliers on the pool weights; 1.0 = unchanged)
AGE_COMPLAINT_MULT = {
    "child": {
        "Fever": 3.0, "Vomiting": 2.0, "Diarrhea": 2.0, "Ear pain (Otalgia)": 3.0,
        "Laceration": 2.0, "Fracture": 1.5, "Head injury": 2.0, "Sore throat": 1.5,
        "Rash": 1.5, "Insect bite": 2.0, "Fall": 2.0, "Cough": 2.0, "Seizure": 1.5,
        "Chest pain": 0.2, "Palpitations": 0.3, "Back pain": 0.2, "Hypertensive urgency": 0.05,
        "Suicidal ideation": 0.3, "Medication refill": 0.1, "Dysuria": 0.5,
        "Altered mental status": 0.5, "Hematemesis": 0.3, "Syncope": 0.5,
    },
    "older": {
        "Fall": 4.0, "Chest pain": 1.8, "Shortness of breath": 1.8, "Syncope": 2.0,
        "Altered mental status": 2.0, "Dizziness": 2.0, "Hematemesis": 1.5,
        "Focal weakness": 2.5, "Facial droop": 2.5, "Hypertensive urgency": 2.0,
        "Fracture": 2.0, "Dehydration": 2.0, "Sepsis symptoms": 1.5, "Fever": 0.8,
        "Laceration": 0.7, "Sprain": 0.6, "Insect bite": 0.7, "Ear pain (Otalgia)": 0.5,
        "Suicidal ideation": 0.6,
    },
}

VITALS = {  # ADULT ranges; scaled by age below
    1: dict(hr=(120, 180), rr=(30, 50), spo2=(70, 90),  sbp=(60, 90),   temp=(35.0, 41.0)),
    2: dict(hr=(100, 150), rr=(22, 35), spo2=(85, 95),  sbp=(85, 190),  temp=(35.5, 40.5)),
    3: dict(hr=(75, 110),  rr=(14, 22), spo2=(93, 99),  sbp=(100, 165), temp=(36.0, 39.5)),
    4: dict(hr=(60, 100),  rr=(12, 20), spo2=(95, 100), sbp=(105, 155), temp=(36.0, 38.5)),
    5: dict(hr=(55, 95),   rr=(10, 18), spo2=(97, 100), sbp=(105, 145), temp=(36.0, 37.8)),
}

# (age < limit, hr multiplier, rr multiplier, sbp multiplier)
AGE_VITAL_SCALE = [
    (1,   1.70, 2.60, 0.75),   # infant
    (3,   1.50, 2.00, 0.78),   # toddler
    (6,   1.30, 1.70, 0.82),   # preschool
    (12,  1.12, 1.35, 0.86),   # school age
    (18,  1.00, 1.05, 0.95),   # adolescent
    (65,  1.00, 1.00, 1.00),   # adult
    (999, 0.97, 1.00, 1.08),   # older adult (slower HR, higher baseline BP)
]

COMPLAINT_VITALS = {  # adult values; hr/rr/sbp overrides are age-scaled too
    "Fever":                 dict(temp=(38.0, 40.5), hr=(90, 130)),
    "Sepsis symptoms":       dict(temp=(38.3, 40.5), hr=(100, 150), rr=(22, 35), sbp=(80, 110)),
    "Anaphylaxis":           dict(sbp=(60, 100), hr=(110, 160), rr=(22, 36), spo2=(80, 94)),
    "Respiratory distress":  dict(rr=(26, 40), spo2=(70, 90), hr=(110, 160)),
    "Shortness of breath":   dict(rr=(20, 32), spo2=(82, 95), hr=(90, 130)),
    "Palpitations":          dict(hr=(110, 180)),
    "Hematemesis":           dict(hr=(100, 140), sbp=(80, 110)),
    "Postpartum hemorrhage": dict(hr=(120, 160), sbp=(60, 95)),
    "Dehydration":           dict(hr=(100, 130), sbp=(90, 110)),
    "Hypoglycemia":          dict(glucose=(30, 69), hr=(90, 120)),
    "Hyperglycemia":         dict(glucose=(250, 600), rr=(20, 30)),
    "Hypothermia":           dict(temp=(30.0, 35.5), hr=(40, 60)),
    "Hypertensive urgency":  dict(sbp=(180, 230), hr=(80, 110)),
    "Cellulitis":            dict(temp=(37.8, 39.0)),
    "Vomiting":              dict(hr=(90, 115)),
    "Diarrhea":              dict(hr=(90, 115)),
}

UNDERTRIAGE_PROB = 0.05   # vitals look SICKER than the assigned ESI
OVERTRIAGE_PROB  = 0.03   # vitals look MILDER than the assigned ESI


ARRIVAL_TO_TRIAGE   = {1: (0, 1),  2: (1, 5),  3: (5, 15),  4: (15, 30), 5: (30, 60)}
TRIAGE_TO_TREATMENT = {1: (0, 5),  2: (5, 15), 3: (15, 30), 4: (30, 60), 5: (30, 90)}
TREATMENT_TO_END    = {1: (30, 240), 2: (30, 360), 3: (60, 480), 4: (30, 240), 5: (15, 180)}

OUTCOMES = ["Admitted", "Discharged", "Transferred", "Left against medical advice", "Deceased"]
OUTCOME_WEIGHTS = {
    1: [48, 10, 15, 5, 22],
    2: [40, 35, 15, 9, 1],
    3: [25, 60, 8, 6.9, 0.1],
    4: [6, 85, 2, 7, 0],
    5: [2, 89, 1, 8, 0],
}

RESOURCES = ["labs", "imaging", "iv_fluids", "iv_im_neb_meds", "specialty_consult", "procedure"]
BASE_AFFINITY = dict(labs=1.0, imaging=1.0, iv_fluids=0.5, iv_im_neb_meds=1.0,
specialty_consult=0.4, procedure=0.3)

# ESI definition: 5 -> 0 resources, 4 -> 1 resource, 3 -> 2+ resources, 1-2 -> many
RESOURCE_COUNT = {1: (3, 6), 2: (2, 5), 3: (2, 4), 4: (1, 1), 5: (0, 0)}

# Which resource types a complaint tends to need (overrides BASE_AFFINITY for that type)
COMPLAINT_RESOURCES = {
    "Chest pain":          dict(labs=6, imaging=5, iv_fluids=0.5, iv_im_neb_meds=2),
    "Shortness of breath": dict(labs=4, imaging=5, iv_im_neb_meds=4),
    "Abdominal pain":      dict(labs=6, imaging=5, iv_fluids=2, iv_im_neb_meds=3),
    "Fever":               dict(labs=5, imaging=2, iv_fluids=2, iv_im_neb_meds=3),
    "Sepsis symptoms":     dict(labs=8, imaging=3, iv_fluids=8, iv_im_neb_meds=6),
    "Fracture":            dict(labs=0.2, imaging=8, iv_im_neb_meds=3, specialty_consult=4, procedure=3),
    "Extremity injury":    dict(labs=0.1, imaging=8, iv_im_neb_meds=2, procedure=1),
    "Laceration":          dict(labs=0.1, imaging=0.3, iv_im_neb_meds=0.5, procedure=9),
    "Head injury":         dict(labs=1, imaging=8, specialty_consult=1),
    "Sprain":              dict(labs=0.1, imaging=6, iv_im_neb_meds=1),
    "Headache":            dict(labs=2, imaging=3, iv_im_neb_meds=4),
    "Vomiting":            dict(labs=3, imaging=0.5, iv_fluids=5, iv_im_neb_meds=4),
    "Diarrhea":            dict(labs=3, imaging=0.3, iv_fluids=5, iv_im_neb_meds=2),
    "Dehydration":         dict(labs=6, imaging=0.2, iv_fluids=9, iv_im_neb_meds=2),
    "Dysuria":             dict(labs=6, imaging=0.2, iv_im_neb_meds=2),
    "Flank pain":          dict(labs=5, imaging=5, iv_im_neb_meds=4),
    "Seizure":             dict(labs=5, imaging=4, iv_im_neb_meds=5, specialty_consult=2),
    "Focal weakness":      dict(labs=5, imaging=8, specialty_consult=3),
    "Facial droop":        dict(labs=5, imaging=8, specialty_consult=3),
    "Suicidal ideation":   dict(labs=3, imaging=0.1, iv_fluids=0.1, iv_im_neb_meds=0.5, specialty_consult=8),
    "Anaphylaxis":         dict(labs=1, imaging=0.3, iv_fluids=4, iv_im_neb_meds=9),
    "Drug overdose":       dict(labs=8, imaging=1, iv_fluids=4, iv_im_neb_meds=5, specialty_consult=3),
    "Fall":                dict(labs=1.5, imaging=6, iv_im_neb_meds=1.5, procedure=0.8),
    "Syncope":             dict(labs=6, imaging=2, iv_fluids=2),
}
RESOURCE_NOISE_PROB = 0.06   # ESI 4/5 sometimes end up needing one more resource than expected


BLOOD_TYPES = {"O+": 37, "A+": 34, "B+": 9, "AB+": 3, "O-": 7, "A-": 6, "B-": 2, "AB-": 1}
HISTORY     = ["Hypertension", "Type 2 diabetes", "Asthma", "COPD", "Coronary artery disease",
"Chronic kidney disease", "Hypothyroidism", "Epilepsy"]
ALLERGIES   = ["Penicillin", "Sulfa drugs", "NSAIDs", "Latex", "Peanuts", "Shellfish", "Aspirin"]
MEDICATIONS = ["Metformin", "Lisinopril", "Amlodipine", "Atorvastatin", "Omeprazole",
"Salbutamol inhaler", "Aspirin", "Levothyroxine"]



def age_group(age):
    return "child" if age < 18 else ("older" if age >= 65 else "adult")


def pick_age():
    group = random.choices(["child", "adult", "older"], weights=[15, 60, 25])[0]
    if group == "child":
        return random.randint(0, 17)
    if group == "adult":
        return random.randint(18, 64)
    return min(100, int(random.triangular(65, 100, 70)))


def pick_list(options, max_items, p_none):
    if random.random() < p_none:
        return "None reported"   # not "None": pandas reads the string "None" as missing (NaN)
    return ", ".join(random.sample(options, random.randint(1, max_items)))


def age_scale(age):
    for limit, hr_m, rr_m, sbp_m in AGE_VITAL_SCALE:
        if age < limit:
            return {"hr": hr_m, "rr": rr_m, "sbp": sbp_m}
    return {"hr": 1.0, "rr": 1.0, "sbp": 1.0}


def scale_range(rng, m):
    return (round(rng[0] * m), round(rng[1] * m)) if m != 1.0 else rng


def narrow(base, override):
    """Intersect two (min, max) ranges. If they don't overlap, trust the complaint."""
    lo, hi = max(base[0], override[0]), min(base[1], override[1])
    return (lo, hi) if lo <= hi else override


def weighted_sample(items, weights, k):
    """Weighted sampling WITHOUT replacement (Efraimidis-Spirakis)."""
    keyed = sorted(items, key=lambda it: random.random() ** (1.0 / weights[it]), reverse=True)
    return keyed[:k]


def minutes_between(a, b):
    return int((b - a).total_seconds() // 60)


# =============================================================== patient (demographics)
def build_patient(i):
    gender = random.choice(["Male", "Female"])
    age = pick_age()
    child = age < 18
    if age < 6:
        job = "None (child)"
    elif child:
        job = "Student"
    elif age >= 65 and random.random() < 0.6:
        job = "Retired"
    else:
        job = faker.job()
    return {
        "patient_id": f"R{i + 1:06}",
        "first_name": faker.first_name_male() if gender == "Male" else faker.first_name_female(),
        "last_name": faker.last_name(),
        "age": age,
        "gender": gender,
        "address": faker.address().replace("\n", ", "),
        "phone": faker.phone_number(),
        "blood_type": random.choices(list(BLOOD_TYPES), weights=list(BLOOD_TYPES.values()))[0],
        "patient_history": pick_list(HISTORY, 3, 0.9 if child else 0.35),
        "allergies": pick_list(ALLERGIES, 2, 0.8),
        "medications": pick_list(MEDICATIONS, 3, 0.9 if child else 0.4),
        "job": job,
        "emergency_contact": faker.name(),
        "emergency_contact_phone": faker.phone_number(),
    }


# =============================================================== clinical pieces
def pick_complaint(esi, gender, age):
    mult = AGE_COMPLAINT_MULT.get(age_group(age), {})
    pool = {}
    for c, w in ESI_COMPLAINTS[esi].items():
        if c in FEMALE_ONLY and (gender != "Female" or age < 12):
            continue
        if c == "Postpartum hemorrhage" and not 15 <= age <= 50:
            continue
        if c == "Suicidal ideation" and age < 10:
            continue
        pool[c] = w * mult.get(c, 1.0)
    return random.choices(list(pool), weights=list(pool.values()))[0]


def pick_vitals(esi, complaint, age):
    # 1) triage noise: vitals may belong to a neighbouring level
    r = random.random()
    if r < UNDERTRIAGE_PROB:
        level = max(1, esi - 1)
    elif r < UNDERTRIAGE_PROB + OVERTRIAGE_PROB:
        level = min(5, esi + 1)
    else:
        level = esi
    error = "under" if level < esi else ("over" if level > esi else "none")

    # 2) age-scale the level's ranges, then narrow with (age-scaled) complaint overrides
    scale = age_scale(age)
    adj = lambda name, rng: scale_range(rng, scale.get(name, 1.0))
    ranges = {n: adj(n, rng) for n, rng in VITALS[level].items()}
    ranges["glucose"] = (70, 160)
    for name, ov in COMPLAINT_VITALS.get(complaint, {}).items():
        ranges[name] = narrow(ranges[name], adj(name, ov))

    vitals = {
        "heart_rate":    random.randint(*ranges["hr"]),
        "resp_rate":     random.randint(*ranges["rr"]),
        "spo2":          random.randint(*ranges["spo2"]),
        "systolic_bp":   random.randint(*ranges["sbp"]),
        "temperature_c": round(random.uniform(*ranges["temp"]), 1),
        "glucose_mgdl":  random.randint(*ranges["glucose"]),
    }
    return vitals, error


def pick_resources(esi, complaint):
    lo, hi = RESOURCE_COUNT[esi]
    n = random.randint(lo, hi)
    if esi in (4, 5) and random.random() < RESOURCE_NOISE_PROB:
        n += 1
    overrides = COMPLAINT_RESOURCES.get(complaint, {})
    weights = {r: max(0.05, overrides.get(r, BASE_AFFINITY[r])) for r in RESOURCES}
    chosen = set(weighted_sample(RESOURCES, weights, n))
    flags = {r: int(r in chosen) for r in RESOURCES}
    flags["resources_count"] = n
    return flags


def build_clinical_record(age, gender):
    esi = random.choices(list(ESI_WEIGHTS), weights=list(ESI_WEIGHTS.values()))[0]
    complaint = pick_complaint(esi, gender, age)
    vitals, triage_error = pick_vitals(esi, complaint, age)

    arrival   = faker.date_time_between(start_date="-1y", end_date="-2d")  # all times stay in the past
    triage    = arrival   + timedelta(minutes=random.randint(*ARRIVAL_TO_TRIAGE[esi]))
    treatment = triage    + timedelta(minutes=random.randint(*TRIAGE_TO_TREATMENT[esi]))
    end       = treatment + timedelta(minutes=random.randint(*TREATMENT_TO_END[esi]))

    return {
        "chief_complaint": complaint,
        "triage_level": ESI_LEVELS[esi],
        **vitals,
        "arrival_time": arrival.strftime(FMT),
        "triage_time": triage.strftime(FMT),
        "treatment_time": treatment.strftime(FMT),
        "discharge_time": end.strftime(FMT),   # for "Deceased" this is time of disposition
        "door_to_triage_min": minutes_between(arrival, triage),
        "door_to_provider_min": minutes_between(arrival, treatment),
        "length_of_stay_min": minutes_between(arrival, end),
        **pick_resources(esi, complaint),
        "outcome": random.choices(OUTCOMES, weights=OUTCOME_WEIGHTS[esi])[0],
        "triage_error_truth": triage_error,    # hidden ground truth: DROP before training
    }



RENAME = {
    "first_name": "F.name", "last_name": "L.name", "phone": "Phone", "job": "Job",
    "patient_history": "Patient_history", "emergency_contact": "Emergency_contact",
    "emergency_contact_phone": "Emergency_contact_phone",
    "chief_complaint": "Chief_complaint", "triage_level": "Triage_level",
    "heart_rate": "Heart_rate", "resp_rate": "Resp_rate", "spo2": "SpO2",
    "systolic_bp": "Systolic_BP", "temperature_c": "Temperature_C",
    "glucose_mgdl": "Glucose_mgdl", "triage_time": "Triage_time",
    "treatment_time": "Treatment_time", "discharge_time": "Discharge_time",
    "outcome": "Outcome",
}

if __name__ == "__main__":
    rows = []
    for i in range(N_PATIENTS):
        patient = build_patient(i)
        rows.append({**patient, **build_clinical_record(patient["age"], patient["gender"])})

    df = pd.DataFrame(rows)


    df.drop(columns=["triage_error_truth"]).rename(columns=RENAME).to_csv("er_patients.csv", index=False)

    df = df.rename(columns=RENAME)
    df.to_csv("er_patients_with_truth.csv", index=False)

    print(df.shape)
    print("\nESI mix:\n", df["Triage_level"].value_counts(normalize=True).sort_index().round(3))
    print("\nMortality:", round((df["Outcome"] == "Deceased").mean(), 4))
    print("\nTriage error truth:\n", df["triage_error_truth"].value_counts(normalize=True).round(3))
    print("\nMean resources by ESI:\n", df.groupby("Triage_level")["resources_count"].mean().round(2))
    print("\nMedian LOS (min) by ESI:\n", df.groupby("Triage_level")["length_of_stay_min"].median())
