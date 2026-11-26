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

## Progress

- [x] Environment setup (venv, Docker, PostgreSQL)
- [x] Raw data and folder structure
- [x] **Bronze layer: Raw → Parquet with metadata and row-count validation**
- [ ] EDA on Bronze
- [ ] Silver layer (clean, join transaction + identity)
- [ ] Gold layer (features, KPIs)
- [ ] ML training and MLflow tracking
- [ ] Streamlit dashboard with pipeline monitoring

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

## How to Run

```fish
source .venv/bin/activate.fish
python src/processing/spark_job.py
```

## Dataset

[IEEE-CIS Fraud Detection](https://www.kaggle.com/c/ieee-fraud-detection) (Kaggle). Place the CSVs in `data/raw/`.