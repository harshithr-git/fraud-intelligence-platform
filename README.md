# Real-Time Fraud Detection & Intelligence Platform

End-to-end data engineering project on the IEEE-CIS Fraud Detection dataset (Kaggle), built with a medallion architecture (Raw → Bronze → Silver → Gold) and a PostgreSQL warehouse.

**Live dashboard:** https://fraud-intelligence-platform-gg3duanll5wmsymibdhuzr.streamlit.app/

> Runs on free tiers. After idle time, the first load can take a few seconds while the app and database wake up.

## Architecture

```
Raw (CSV) → Bronze (Parquet + metadata) → Silver (clean, joined) → Gold (features, KPIs, logs)
                                                                     ↓
                                                      PostgreSQL warehouse (star schema)
                                                                     ↓
                                                  summary tables → Neon → Streamlit dashboard
```

## Tech Stack

Python, PySpark, PostgreSQL, Parquet, Docker Compose, Streamlit, Plotly, Neon, Git/GitHub. Planned for the ML part: scikit-learn, LightGBM, MLflow.

## Project Structure

```
project_1/
├── data/                  # raw, bronze, silver, gold (not committed)
├── src/
│   ├── ingestion/         # load_raw.py, validate.py
│   ├── processing/        # spark_job.py, silver_job.py, gold_job.py,
│   │                      # load_silver_pg.py, load_gold_pg.py, quality_checks.py
│   ├── database/          # connection.py, pipeline_log.py, schema.sql
│   └── dashboard/         # app.py, requirements.txt
├── notebooks/
├── run_pipeline.py
├── docker-compose.yml
└── .env                   # local only, git-ignored
```

## Pipeline

| Layer | What happens | Rows |
|---|---|---|
| Bronze | 4 raw CSVs written to Parquet with `ingestion_ts`, `source_file`, `batch_id` | 1,383,371 |
| Silver | Cleaned; transactions LEFT JOIN identity on `TransactionID`, with a `has_identity` flag | 1,097,231 |
| Gold | Analytics-ready features | 1,097,231 |
| Warehouse | `fact_transactions` plus `dim_product`, `dim_card`, `dim_device` in PostgreSQL | 1,097,231 |

- Column names stay as in the raw data in Bronze. For example, `id-01` becomes `id_01` only in Silver.
- Each Bronze folder is read back and its row count checked against the raw file (all four datasets match).
- Every stage writes to a `pipeline_log` table, and data quality checks run after the load.
- `sample_submission.csv` stays in Raw.

## Data Modelling EDA

`notebooks/eda_data_modelling.sql` checks the raw tables in `fraud_db` before the warehouse build.

| Finding | Result |
|---|---|
| Train transactions / identity rows | 590,540 / 144,233 |
| Identity coverage | 24.42% of transactions (optional, 1 to 0-or-1) |
| Orphan identity rows | 0 |
| Train/test `TransactionID` overlap | 0 |
| Time split | Test starts about 30 days after train ends, so validation must be time-based |
| Cardinality | ProductCD 5, card4 4, card6 4, DeviceType 2, P_emaildomain 59, DeviceInfo 1,786 |

**Design decisions**
- `TransactionID` is the primary key. Identity is optional and has a foreign key to transactions.
- Validation is time-based, never random.
- Large feature tables stay in Parquet. Only modelled, queryable tables go into Postgres.
- Silver cleaning uses `NULLIF(col, 'NaN')` and proper type casts.

**Issues fixed:** raw columns loaded as text needed casts (`"isFraud"::int`, `::numeric`) before aggregating, because text sorts alphabetically.

## Cloud Deployment

The full warehouse (about 1.7 GB) is bigger than free database tiers allow, and PySpark is too heavy for free hosting. So the project is split:

| Part | Runs on |
|---|---|
| PySpark ETL and full warehouse | Local (Docker) |
| `pipeline_log`, `kpi_summary`, `kpi_fraud_by_product` | Neon Postgres (free tier) |
| Dashboard | Streamlit Community Cloud, auto-deployed from this repo |

- The dashboard connects with a **read-only** Neon user (SELECT on the 3 summary tables only).
- Credentials are kept in Streamlit Secrets (cloud) and a git-ignored `.env` (local). No secrets are in the repo.
- Queries are cached for 10 minutes with `st.cache_data`, and the Refresh button clears the cache.
- The cloud dashboard is a snapshot: after a local pipeline run, the summary tables are copied to Neon again.

## Run Locally

1. Clone the repo, create a virtual environment and install the requirements.
2. Copy `.env.example` to `.env` and fill in the database settings.
3. Download the dataset into `data/raw/` (not included).
4. Start PostgreSQL with Docker Compose and run `python run_pipeline.py`.
5. Start the dashboard: `streamlit run src/dashboard/app.py`

## Status

- [x] Data engineering pipeline, warehouse and quality checks
- [x] Pipeline monitoring dashboard, deployed publicly
- [ ] ML models (Logistic Regression, Decision Tree, Random Forest, LightGBM) with time-aware validation and PR-AUC
- [ ] MLflow experiment tracking

## Dataset

[IEEE-CIS Fraud Detection](https://www.kaggle.com/c/ieee-fraud-detection) (Kaggle). Place the CSVs in `data/raw/`.