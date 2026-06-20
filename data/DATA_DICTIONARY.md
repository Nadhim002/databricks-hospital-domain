# Raw Data Dictionary

Synthetic healthcare landing-zone data for the Bronze ingestion layer. All patient names are tokenized (`SYN_P###`) — not real PHI.

Autoloader still uses **`inferSchema: true`**. Input validation runs in Bronze via `src/bronze_input_handling.py` — bad rows are quarantined, not loaded into main Bronze tables.

## Files

Local copies live under `data/raw/`. Schema reference JSON files are in `data/schemas/`.

| File (`data/raw/`) | Entity | Valid rows | Bad rows | Total |
|------|--------|------------|----------|-------|
| `patient_raw.csv` | Patients | 194 | 6 | 200 |
| `hospital_raw.csv` | Hospitals | 194 | 6 | 200 |
| `diagnosis_raw.csv` | Diagnoses | 194 | 6 | 200 |
| `visit_raw.csv` | Visits | 190 | 10 | 200 |

Schema reference files live in `data/schemas/*.json` (optional documentation — Bronze uses `inferSchema`).

---

## Bronze input handling

Valid rows → `ibrahim.bronze.<entity>_raw`  
Rejected rows → `ibrahim.bronze.quarantine_<entity>_raw`

| Entity | Validation rules |
|--------|------------------|
| **Patient** | Null `patient_id`, null `dob`, invalid `gender`, both names null, duplicate `patient_id` |
| **Hospital** | Null `hospital_id`, null `hospital_name`, negative `bed_count`, invalid `hospital_type`, duplicate `hospital_id` |
| **Diagnosis** | Null `diagnosis_code`, null `diagnosis_desc`, null `diagnosis_category`, invalid `is_chronic`, duplicate `diagnosis_code` |
| **Visit** | Null keys/dates, discharge before admission, null/negative `cost`, invalid enums, orphan FKs, duplicate `visit_id` |

### Quarantine rejection reasons

| Code | Applies to |
|------|------------|
| `NULL_PATIENT_ID` | patient, visit |
| `NULL_DOB` | patient |
| `INVALID_GENDER` | patient |
| `NULL_PATIENT_NAME` | patient |
| `DUPLICATE_PATIENT_ID` | patient |
| `NULL_HOSPITAL_ID` | hospital |
| `NULL_HOSPITAL_NAME` | hospital |
| `NEGATIVE_BED_COUNT` | hospital |
| `INVALID_HOSPITAL_TYPE` | hospital |
| `DUPLICATE_HOSPITAL_ID` | hospital |
| `NULL_DIAGNOSIS_CODE` | diagnosis |
| `NULL_DIAGNOSIS_DESC` | diagnosis |
| `NULL_DIAGNOSIS_CATEGORY` | diagnosis |
| `INVALID_IS_CHRONIC` | diagnosis |
| `DUPLICATE_DIAGNOSIS_CODE` | diagnosis |
| `NULL_VISIT_ID` | visit |
| `NULL_OR_INVALID_ADMISSION_DATE` | visit |
| `NULL_OR_INVALID_DISCHARGE_DATE` | visit |
| `DISCHARGE_BEFORE_ADMISSION` | visit |
| `NULL_COST` | visit |
| `NEGATIVE_COST` | visit |
| `INVALID_VISIT_TYPE` | visit |
| `INVALID_DISCHARGE_DISPOSITION` | visit |
| `ORPHAN_PATIENT_ID` | visit |
| `ORPHAN_HOSPITAL_ID` | visit |
| `ORPHAN_DIAGNOSIS_CODE` | visit |
| `DUPLICATE_VISIT_ID` | visit |

Visits Bronze runs **after** patients, hospitals, and diagnosis Bronze tasks so FK checks work on the first pipeline run.

---

## patient_raw

| Column | Type | Required | Example | Notes |
|--------|------|----------|---------|-------|
| `patient_id` | string | yes | `P001` | Primary key |
| `first_name` | string | no | `SYN_P001_FN` | Synthetic token (PII) |
| `last_name` | string | no | `SYN_P001_LN` | Synthetic token (PII) |
| `gender` | string | no | `M` | M / F / O / U |
| `dob` | date | no | `1980-02-14` | ISO `yyyy-MM-dd` |
| `city` | string | no | `Mumbai` | |
| `state` | string | no | `MH` | Indian state code |
| `insurance_type` | string | no | `Private` | Private / Public / Government |
| `created_at` | timestamp | no | `2025-01-01T00:00:00Z` | Source record creation time |

### Bad rows

| Row | Issue | → Quarantine reason |
|-----|-------|---------------------|
| Empty `patient_id` | Null primary key | `NULL_PATIENT_ID` |
| `P017` | Null `dob` | `NULL_DOB` |
| `P018` | Gender `X` | `INVALID_GENDER` |
| `P019` | Both names null | `NULL_PATIENT_NAME` |
| Duplicate `P001` | Second row | `DUPLICATE_PATIENT_ID` |
| Duplicate `P002` | Second row | `DUPLICATE_PATIENT_ID` |

---

## hospital_raw

| Column | Type | Required | Example | Notes |
|--------|------|----------|---------|-------|
| `hospital_id` | string | yes | `H001` | Primary key |
| `hospital_name` | string | yes | `Apollo Main Hospital` | |
| `city` | string | no | `Chennai` | |
| `state` | string | no | `TN` | |
| `bed_count` | integer | no | `850` | Must be >= 0 |
| `hospital_type` | string | no | `Private` | Private / Government |
| `accreditation_level` | string | no | `NABH` | NABH / JCI |

### Bad rows

| Row | Issue | → Quarantine reason |
|-----|-------|---------------------|
| Empty `hospital_id` | Null primary key | `NULL_HOSPITAL_ID` |
| `H006` | Null `hospital_name` | `NULL_HOSPITAL_NAME` |
| Duplicate `H002` | Second row | `DUPLICATE_HOSPITAL_ID` |
| `H007` | `bed_count = -100` | `NEGATIVE_BED_COUNT` |
| `H008` | `hospital_type = Unknown` | `INVALID_HOSPITAL_TYPE` |

`H009` (null `bed_count`) is **allowed** — bed count is optional.

---

## diagnosis_raw

| Column | Type | Required | Example | Notes |
|--------|------|----------|---------|-------|
| `diagnosis_code` | string | yes | `D001` | Internal code (maps to ICD-10) |
| `diagnosis_desc` | string | yes | `Hypertension` | |
| `diagnosis_category` | string | yes | `Cardiology` | Used by Gold KPI queries |
| `icd10_code` | string | no | `I10` | Standard ICD-10 code |
| `is_chronic` | integer | no | `1` | 1 = chronic, 0 = acute |

### Bad rows

| Row | Issue | → Quarantine reason |
|-----|-------|---------------------|
| Empty `diagnosis_code` | Null primary key | `NULL_DIAGNOSIS_CODE` |
| `D006` | Null `diagnosis_desc` | `NULL_DIAGNOSIS_DESC` |
| `D007` | Null `diagnosis_category` | `NULL_DIAGNOSIS_CATEGORY` |
| Duplicate `D001` | Second row | `DUPLICATE_DIAGNOSIS_CODE` |
| `D008` | `is_chronic = 2` | `INVALID_IS_CHRONIC` |

---

## visit_raw

| Column | Type | Required | Example | Notes |
|--------|------|----------|---------|-------|
| `visit_id` | string | yes | `V1001` | Primary key |
| `patient_id` | string | yes | `P001` | FK → `patient_raw` |
| `hospital_id` | string | yes | `H003` | FK → `hospital_raw` |
| `admission_date` | date | yes | `2025-01-01` | ISO `yyyy-MM-dd` |
| `discharge_date` | date | yes | `2025-01-05` | Must be >= `admission_date` |
| `diagnosis_code` | string | no | `D003` | FK → `diagnosis_raw` |
| `visit_type` | string | no | `Inpatient` | Inpatient / Outpatient / Emergency |
| `discharge_disposition` | string | no | `Home` | Home / Transfer / Deceased |
| `cost` | double | yes | `12000` | Treatment cost |
| `currency` | string | no | `INR` | ISO currency code |

### Bad rows

| visit_id | Issue | → Quarantine reason |
|----------|-------|---------------------|
| `V9999` | Discharge before admission | `DISCHARGE_BEFORE_ADMISSION` |
| `V9998` | Orphan patient `P999` | `ORPHAN_PATIENT_ID` |
| `V9997` | Null `cost` | `NULL_COST` |
| `V1001` (duplicate) | Duplicate visit ID | `DUPLICATE_VISIT_ID` |
| Empty `visit_id` | Null primary key | `NULL_VISIT_ID` |
| `V9996` | Null `patient_id` | `NULL_PATIENT_ID` |
| `V9995` | Null `hospital_id` | `NULL_HOSPITAL_ID` |
| `V9994` | Null `admission_date` | `NULL_OR_INVALID_ADMISSION_DATE` |
| `V9993` | Invalid `visit_type` | `INVALID_VISIT_TYPE` |
| `V9992` | Negative `cost` | `NEGATIVE_COST` |
| `V9991` | Orphan hospital `H999` | `ORPHAN_HOSPITAL_ID` |
| `V9990` | Invalid `discharge_disposition` | `INVALID_DISCHARGE_DISPOSITION` |

---

## Uploading to ADLS staging

Copy from `data/raw/` to ADLS:

```
abfss://data@<storage>/staging/patients/patient_raw.csv    # from data/raw/patient_raw.csv
abfss://data@<storage>/staging/hospitals/hospital_raw.csv   # from data/raw/hospital_raw.csv
abfss://data@<storage>/staging/diagnosis/diagnosis_raw.csv # from data/raw/diagnosis_raw.csv
abfss://data@<storage>/staging/visits/visit_raw.csv        # from data/raw/visit_raw.csv
```

After ingestion, review quarantined data:

```sql
SELECT rejection_reason, COUNT(*) FROM ibrahim.bronze.quarantine_visit_raw GROUP BY rejection_reason;
```
