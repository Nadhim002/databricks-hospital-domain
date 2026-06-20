# Azure Databricks Healthcare End-to-End Pipeline

Medallion data pipeline (Bronze → Silver → Gold) for healthcare visit analytics on Azure Databricks. Raw CSV files land in ADLS, Autoloader ingests them with validation, Silver builds dimensions and facts, and Gold produces 30-day readmission KPIs.

## What it does

| Layer | Purpose | Key outputs |
|-------|---------|-------------|
| **Bronze** | Ingest raw CSV via Autoloader; validate and quarantine bad rows | `ibrahim.bronze.*_raw`, `ibrahim.bronze.quarantine_*` |
| **Silver** | Clean, deduplicate, mask PII, join dimensions to visits | `dim_patient`, `dim_hospital`, `dim_diagnosis`, `fact_visit` |
| **Gold** | Business KPIs for BI and reporting | `hospital_disease_kpi`, `hospital_operations_kpi`, `cost_analysis_kpi` |

Rejected rows never reach Silver. They stay in Bronze quarantine tables with a `rejection_reason`.

## Architecture

```
ADLS staging (CSV)
       │
       ▼
  Autoloader (Bronze notebooks)
       │
       ▼
  bronze_input_handling.py  ──valid──►  bronze.*_raw
       │                                    │
       └──reject──►  quarantine_*            ▼
                                         Silver (dims + fact)
                                              │
                                              ▼
                                         Gold (readmission KPIs)
```

Job task order is defined in `resources/job.yml`: patients, hospitals, and diagnosis run in parallel at Bronze/Silver; visits Bronze waits for all three (FK validation); fact and Gold run last.

## Prerequisites

- Azure Databricks workspace with Unity Catalog
- ADLS Gen2 account: `ibrahimstorage` with container `data`
- Catalog/schema: `ibrahim` (bronze, silver, gold)
- Databricks Asset Bundles CLI (`databricks` CLI v0.200+)
- Sample CSVs uploaded to ADLS staging paths (see below)

## Project structure

```
healthcare-end-to-end-project/
├── databricks.yml              # Bundle config (dev/prod targets)
├── resources/
│   └── job.yml                 # 11-task pipeline orchestration
├── notebooks/
│   ├── bronze/                 # Autoloader + validation (4 notebooks)
│   ├── silver/                 # Dimensions + fact_visit (4 notebooks)
│   └── gold/                   # BI KPI tables (3 notebooks)
├── src/
│   ├── bronze_input_handling.py  # Bronze validation + quarantine routing
│   └── path_utils.py             # Resolves src/ path from notebook location
├── data/
│   ├── raw/                    # Sample CSV files (upload to ADLS staging)
│   ├── schemas/                # JSON schema reference docs
│   └── DATA_DICTIONARY.md      # Column definitions + bad-row catalog
├── docs/
│   └── diagrams/               # PlantUML + Mermaid ER diagrams
└── .github/workflows/          # CI deploy to Databricks (optional)
```

### Notebook inventory

| Folder | Notebook | Output |
|--------|----------|--------|
| `notebooks/bronze/` | `patients_raw_data_ingestion` | `bronze.patient_raw` |
| | `hospitals_raw_data_ingestion` | `bronze.hospital_raw` |
| | `diagnosis_raw_data_ingestion` | `bronze.diagnosis_raw` |
| | `visits_raw_data_ingestion` | `bronze.visit_raw` |
| `notebooks/silver/` | `dim_patient_ingestion` | `silver.dim_patient` |
| | `dim_hospital_ingestion` | `silver.dim_hospital` |
| | `dim_diagnosis_ingestion` | `silver.dim_diagnosis` |
| | `fact_visit_ingestion` | `silver.fact_visit` |
| `notebooks/gold/` | `resubmission_analysis` | `gold.hospital_disease_kpi` |
| | `hospital_operations_kpi` | `gold.hospital_operations_kpi` |
| | `cost_analysis_kpi` | `gold.cost_analysis_kpi` |

## Staging paths (ADLS)

Upload `data/raw/*.csv` to these paths before running the job:

| Entity | ADLS path |
|--------|-----------|
| Patients | `abfss://data@ibrahimstorage.dfs.core.windows.net/staging/patients/` |
| Hospitals | `abfss://data@ibrahimstorage.dfs.core.windows.net/staging/hospitals/` |
| Diagnosis | `abfss://data@ibrahimstorage.dfs.core.windows.net/staging/diagnosis/` |
| Visits | `abfss://data@ibrahimstorage.dfs.core.windows.net/staging/visits/` |

## Deploy and run

### Manual deployment

Set local credentials:

```bash
export DATABRICKS_HOST="https://your-workspace.azuredatabricks.net"
export DATABRICKS_TOKEN="your-token-here"
```

Deploy the bundle (dev or prod target in `databricks.yml`):

```bash
databricks bundle deploy -t dev
```

Run the end-to-end job:

```bash
databricks bundle run end_to_end_healthcare_project_job -t dev
```

If you hit TLS issues locally:

```bash
DATABRICKS_INSECURE_TLS_SKIP_VERIFY=true databricks bundle deploy -t dev
```

### GitHub Actions (optional)

Workflows in `.github/workflows/` auto-deploy on push:

| Branch | Workflow | Target |
|--------|----------|--------|
| `dev` | `deploy-dev.yml` | dev workspace |
| `main` | `deploy-prod.yml` | prod workspace |

Add these repository secrets under **Settings → Secrets and variables → Actions**:

- `DATABRICKS_HOST` — workspace URL (e.g. `https://adb-xxxx.azuredatabricks.net`)
- `DATABRICKS_TOKEN` — personal access token from Databricks → User Settings → Access Tokens

## Key tables

| Schema | Table | Description |
|--------|-------|-------------|
| bronze | `patient_raw`, `hospital_raw`, `diagnosis_raw`, `visit_raw` | Valid ingested rows |
| bronze | `quarantine_*` | Rejected rows with reason |
| silver | `dim_patient` | Deduplicated patients; names hashed (SHA-256) |
| silver | `dim_hospital` | Hospital master |
| silver | `dim_diagnosis` | Diagnosis codes and categories |
| silver | `fact_visit` | Visits enriched with dimension attributes |
| gold | `hospital_disease_kpi` | Readmission rate, cost, visit counts by hospital + diagnosis |
| gold | `hospital_operations_kpi` | LOS, visit mix, bed utilization, transfer/deceased rates by hospital |
| gold | `cost_analysis_kpi` | Cost by insurance, hospital, disease; readmission vs non-readmission spend |

## Sample Gold queries

```sql
-- Highest readmission rate by hospital
SELECT hospital_name, readmission_rate
FROM ibrahim.gold.hospital_disease_kpi
ORDER BY readmission_rate DESC;

-- Disease categories driving most readmissions
SELECT diagnosis_category, SUM(total_readmissions) AS readm
FROM ibrahim.gold.hospital_disease_kpi
GROUP BY diagnosis_category
ORDER BY readm DESC;

-- Longest average length of stay by hospital
SELECT hospital_name, avg_length_of_stay, emergency_visits
FROM ibrahim.gold.hospital_operations_kpi
ORDER BY avg_length_of_stay DESC;

-- Total spend by insurance payer
SELECT insurance_type, SUM(total_cost) AS spend
FROM ibrahim.gold.cost_analysis_kpi
GROUP BY insurance_type
ORDER BY spend DESC;
```

## Data and validation

- Sample data and column definitions: [data/DATA_DICTIONARY.md](data/DATA_DICTIONARY.md)
- Validation logic: `src/bronze_input_handling.py` (nulls, duplicates, invalid enums, orphan FKs, date logic)
- ER diagrams: `docs/diagrams/healthcare_full_er_model.puml`, `docs/diagrams/healthcare_entity_relationship.mmd`
