# Real-Time Fraud Detection & Intelligence Platform

End-to-end data engineering project on the IEEE-CIS Fraud Detection dataset (Kaggle), built with a medallion architecture (Raw → Bronze → Silver → Gold).

## Architecture

```
Raw (CSV) → Bronze (Parquet + metadata) → Silver (clean, joined) → Gold (features, KPIs, predictions, logs)
```

## Tech Stack

Python, PySpark, PostgreSQL, Parquet, scikit-learn, LightGBM, MLflow, Streamlit, Plotly, Docker Compose, Git/GitHub

## Project Structure

```
project_1/
├── data/
│   ├── raw/        # original Kaggle CSVs (not committed)
│   ├── bronze/     # Parquet output (not committed)
│   ├── silver/
│   └── gold/
├── src/
│   ├── ingestion/  # load_raw.py, validate.py
│   ├── processing/ # spark_job.py (Raw → Bronze)
│   └── database/
├── notebooks/
├── docker-compose.yml
└── .env
```


## Bronze Layer

`src/processing/spark_job.py` reads the four raw CSVs and writes them to `data/bronze/` as Parquet. Each record gets three metadata columns:

| Column | Description |
|---|---|
| `ingestion_ts` | Time the record was ingested |
| `source_file` | Name of the source CSV |
| `batch_id` | Unique ID for the ingestion run |

Column names are kept exactly as in the raw data. For example, `id-01` in the test identity file is renamed to `id_01` only in Silver. `sample_submission.csv` stays in Raw.

**Validation:** each Bronze folder is read back and its row count is compared with the raw file.

| Dataset | Rows | Status |
|---|---|---|
| train_transaction | 590,540 | OK |
| train_identity | 144,233 | OK |
| test_transaction | 506,691 | OK |
| test_identity | 141,907 | OK |

## Data Modelling EDA (PostgreSQL)

**Script:** `notebooks/eda_data_modelling.sql`
**Database:** `fraud_db` (Postgres in Docker, container `fdp_postgres`)
**Goal:** Validate the physical data model of the `raw_*` tables before building the Gold layer, and decide what belongs in PostgreSQL vs. Parquet.

### What each check answers

| ID | Check | Decision it drives |
|----|-------|--------------------|
| 0 | Column data types per table | If most columns are `text`, define typed tables for Silver |
| 1A | Rows vs unique `TransactionID` vs nulls | Whether `TransactionID` can be the primary key |
| 2A | Orphan identity rows | Whether identity can have an FK to transactions |
| 2B | Identity coverage | Confirms identity is optional (1 to 0-or-1) |
| 2C | Fraud rate by identity presence | Whether `has_identity` is a useful Gold feature |
| 3A | Train/test ID overlap | Leakage check (expect 0) |
| 3B | Train/test time ranges | Time-based validation instead of random splits |
| 4A | Missing % per column | Columns above ~90% missing: drop or keep as an `is_missing` flag |
| 4B | Categorical cardinality | Lookup table vs plain column |
| 4B-check | How "missing" is stored (`NaN`, `''`, NULL) | Whether Silver needs `NULLIF` cleaning |
| 4C | Numeric ranges | `INTEGER` vs `BIGINT`, `NUMERIC(12,2)` for amounts |
| 6A | Actual PK/FK/UNIQUE constraints | Confirms the schema matches the design |
| 6B | Identity column names (`id_01` vs `id-01`) | Prevents schema mismatch between train and test |

### Findings

| Finding | Result |
|---------|--------|
| Train transactions | 590,540 (matches Bronze) |
| Train identity rows | 144,233 |
| Identity coverage | 24.42% of transactions |
| Orphan identity rows | 0 |
| `TransactionID` null IDs | 0 (uniqueness: confirm with 1A) |
| Train/test ID overlap | 0 |
| Test starts after train ends | Yes. Train ends at 15,811,131, test starts at 18,403,224 (about 30-day gap) |
| Train span / test span | about 182 days / about 183 days |
| Cardinality | ProductCD 5, card4 4, card6 4, DeviceType 2, P_emaildomain 59, DeviceInfo 1,786 |
| Raw columns stored as text | TBD (Query 0) |
| Missing values encoded as | Likely SQL NULL (confirm with 4B-check) |

### Issues found and fixes

| Issue | Cause | Fix |
|-------|-------|-----|
| `function avg(text) does not exist` | `isFraud` stored as text | Cast: `AVG("isFraud"::int)` |
| `MIN`/`MAX` on text sort alphabetically (`'9' > '10'`) | Raw columns loaded as text | Cast to `::numeric` before aggregating |
| Null % undercounted | Missing values may be stored as `''` or `'NaN'`, not SQL NULL | Count all of these as missing in 4A |
| Constraint query error | Typo `table_constraintives` | Use `information_schema.table_constraints` |

### Design decisions

- `TransactionID` is the primary key of the transactions table.
- Identity is optional: 1 transaction to 0 or 1 identity rows. It has an FK to transactions.
- Validation must be time-based, never random, because test comes after train in time.
- Do not copy all Bronze/Silver Parquet into PostgreSQL. Keep the large feature tables in Parquet, and keep only modelled, queryable tables in Postgres.
- Silver cleaning: `NULLIF(col, 'NaN')` and proper type casts (to be confirmed by 4B-check).

### How to run

1. Open `notebooks/eda_data_modelling.sql` in VS Code (SQLTools, connection `fdp_postgres` / `fraud_db`).
2. Select one query at a time and run it with "Run on selection".
3. Record the outputs in the Findings table above.


## How to Run

```fish
source .venv/bin/activate.fish
python src/processing/spark_job.py
```

## Dataset

[IEEE-CIS Fraud Detection](https://www.kaggle.com/c/ieee-fraud-detection) (Kaggle). Place the CSVs in `data/raw/`.