# Fraud Detection Platform

End-to-end batch data engineering project on the IEEE-CIS Fraud Detection dataset (Kaggle), built with a medallion architecture (Raw → Bronze → Silver → Gold) and a PostgreSQL warehouse.

**Live dashboard:** https://fraud-intelligence-platform-gg3duanll5wmsymibdhuzr.streamlit.app/

> Runs on free tiers. After idle time, the first load can take a few seconds while the app and database wake up.

## Architecture

```
Raw (CSV) → Bronze (Parquet + lineage metadata) → Silver (cleaned, joined) → Gold (features)
                                                                                  ↓
                                                                 PostgreSQL warehouse (star schema)
                                                                                  ↓
                                                         summary tables → Neon → Streamlit dashboard
```

## Tech Stack

Python, PySpark, PostgreSQL, Parquet, Docker, Streamlit, Plotly, Neon, Git/GitHub. Planned for the ML part: scikit-learn, LightGBM, MLflow.

## Project Structure

```
fraud-intelligence-platform/
├── data/                  # raw, bronze, silver, gold (not committed)
├── src/
│   ├── ingestion/         # load_raw.py (loads raw CSVs into Postgres for EDA)
│   ├── processing/        # spark_job.py (Bronze), silver_job.py, gold_job.py,
│   │                      # load_gold_pg.py (warehouse), quality_checks.py
│   ├── database/          # connection.py, pipeline_log.py
│   └── dashboard/         # app.py, requirements.txt
├── notebooks/             # 01_eda.ipynb, eda_data_modelling.sql
├── run_pipeline.py        # runs all stages in order and stops on failure
├── Dockerfile
├── docker-compose.yml     # Spark + JupyterLab container
├── requirements.txt
└── .env.example           # copy to .env (git-ignored) and fill in
```

## Pipeline

`run_pipeline.py` runs five stages in order: bronze, silver, gold, warehouse, quality. If a stage crashes, the pipeline stops and logs the failure.

| Layer | What happens | Rows |
|---|---|---|
| Bronze | 4 raw CSVs written to Parquet with `ingestion_ts`, `source_file`, `batch_id` | 1,383,371 |
| Silver | Strings trimmed and lowercased; `''`, `nan`, `null` become real nulls; `id-xx` columns renamed to `id_xx`; transactions LEFT JOIN identity on `TransactionID` with a `has_identity` flag | 1,097,231 |
| Gold | Train and test combined with a `dataset` column; time features (`txn_day`, `txn_hour`, `txn_dow`), `amt_log`, `email_match`; missing text values set to `unknown` | 1,097,231 |
| Warehouse | `fact_transactions` plus `dim_product`, `dim_card`, `dim_device` in PostgreSQL | 1,097,231 |

- Column names stay as in the raw data in Bronze. For example, `id-01` becomes `id_01` only in Silver.
- Each Bronze folder is read back and its row count is checked against the raw file (all four datasets match).
- Every stage writes to a `pipeline_log` table. Five data quality checks run after the warehouse load: null amounts, non-positive amounts, train fraud rate range, no labels in test, and fact table row count equal to Gold.
- The warehouse load is idempotent: it truncates and rebuilds inside one transaction and rolls back on failure.
- `TransactionDT` is an offset in seconds from an unknown start date, so `txn_hour` and `txn_dow` are relative, not calendar values.
- `sample_submission.csv` stays in Raw.

## Data Modelling EDA

`notebooks/eda_data_modelling.sql` checks the raw tables in `fraud_db` before the warehouse build. `notebooks/01_eda.ipynb` repeats the key checks on Bronze with Spark.

| Finding | Result |
|---|---|
| Train transactions / identity rows | 590,540 / 144,233 |
| Identity coverage | 24.42% of transactions (optional, 1 to 0-or-1) |
| Orphan identity rows | 0 |
| Fraud rate with / without identity | 7.85% / 2.09% |
| Train/test `TransactionID` overlap | 0 |
| Time split | Test starts about 30 days after train ends, so validation must be time-based |
| Cardinality | ProductCD 5, card4 4, card6 4, DeviceType 2, P_emaildomain 59, DeviceInfo 1,786 |

**Design decisions**
- `TransactionID` is unique in both transaction and identity data, so it is the join key and the fact table primary key.
- Identity is optional. It is LEFT JOINed into Silver and flagged with `has_identity`, which is a strong signal on its own.
- Validation is time-based, never random.
- Large feature tables stay in Parquet. Only modelled, queryable tables go into Postgres.
- Silver cleaning is done in Spark (see the Pipeline table). The raw Postgres tables are loaded as text, so the EDA SQL casts types explicitly.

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
- The cloud dashboard is a snapshot. After a local pipeline run, the summary tables are copied to Neon manually (a script for this is planned).

## Run Locally

1. Clone the repo and copy `.env.example` to `.env`. Fill in the database settings. Use `DB_HOST=localhost` for scripts on your machine and `DB_HOST=host.docker.internal` inside the container.
2. Download the dataset into `data/raw/` (not included).
3. Start a PostgreSQL instance and create a database named `fraud_db`. For example:
   `docker run -d --name fraud_postgres -e POSTGRES_PASSWORD=<password> -e POSTGRES_DB=fraud_db -p 5432:5432 postgres:16`
4. Build and start the Spark and JupyterLab container (`docker-compose.yml` does not start Postgres):
   `docker compose up -d --build`
5. Run the pipeline inside the container:
   `docker compose exec spark python run_pipeline.py`
6. Optional, to reproduce the SQL EDA: `docker compose exec spark python -m src.ingestion.load_raw`, then run `notebooks/eda_data_modelling.sql`.
7. Dashboard: `pip install -r src/dashboard/requirements.txt`, then `streamlit run src/dashboard/app.py`. It reads `pipeline_log`, `kpi_summary` and `kpi_fraud_by_product`, so those tables must exist in the database it connects to.

## Status

- [x] Data engineering pipeline, warehouse and quality checks
- [x] Pipeline monitoring dashboard, deployed publicly
- [ ] Script to build the KPI summary tables and publish them to Neon
- [ ] ML models (Logistic Regression, Decision Tree, Random Forest, LightGBM) with time-aware validation and PR-AUC
- [ ] MLflow experiment tracking

## Dataset

[IEEE-CIS Fraud Detection](https://www.kaggle.com/c/ieee-fraud-detection) (Kaggle). Place the CSVs in `data/raw/`.