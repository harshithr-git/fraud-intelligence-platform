import io
from pathlib import Path

import pandas as pd

from src.database.connection import get_connection
from src.database.pipeline_log import init_tables, log_stage

ROOT = Path(__file__).resolve().parents[2]
GOLD = ROOT / "data" / "gold" / "gold_features"

COLS = [
    "TransactionID", "isFraud", "dataset", "TransactionDT", "TransactionAmt",
    "ProductCD", "card4", "card6", "DeviceType", "DeviceInfo",
    "P_emaildomain", "R_emaildomain", "addr1", "has_identity",
    "txn_day", "txn_hour", "txn_dow", "amt_log", "email_match",
]

SETUP_SQL = """
CREATE TABLE IF NOT EXISTS gold_features (
    transaction_id  BIGINT,
    is_fraud        SMALLINT,
    dataset         TEXT,
    transaction_dt  BIGINT,
    transaction_amt DOUBLE PRECISION,
    product_cd      TEXT,
    card4           TEXT,
    card6           TEXT,
    device_type     TEXT,
    device_info     TEXT,
    p_emaildomain   TEXT,
    r_emaildomain   TEXT,
    addr1           DOUBLE PRECISION,
    has_identity    BOOLEAN,
    txn_day         INT,
    txn_hour        INT,
    txn_dow         INT,
    amt_log         DOUBLE PRECISION,
    email_match     INT
);

CREATE TABLE IF NOT EXISTS dim_product (
    product_key INT PRIMARY KEY,
    product_cd  TEXT
);

CREATE TABLE IF NOT EXISTS dim_card (
    card_key INT PRIMARY KEY,
    card4    TEXT,
    card6    TEXT
);

CREATE TABLE IF NOT EXISTS dim_device (
    device_key  INT PRIMARY KEY,
    device_type TEXT,
    device_info TEXT
);

CREATE TABLE IF NOT EXISTS fact_transactions (
    transaction_id  BIGINT PRIMARY KEY,
    product_key     INT,
    card_key        INT,
    device_key      INT,
    txn_day         INT,
    txn_hour        INT,
    txn_dow         INT,
    transaction_amt DOUBLE PRECISION,
    amt_log         DOUBLE PRECISION,
    has_identity    BOOLEAN,
    email_match     INT,
    is_fraud        SMALLINT,
    dataset         TEXT
);

TRUNCATE TABLE fact_transactions, dim_product, dim_card, dim_device, gold_features;
"""

WAREHOUSE_SQL = """
INSERT INTO dim_product (product_key, product_cd)
SELECT ROW_NUMBER() OVER (ORDER BY product_cd), product_cd
FROM (SELECT DISTINCT product_cd FROM gold_features) t;

INSERT INTO dim_card (card_key, card4, card6)
SELECT ROW_NUMBER() OVER (ORDER BY card4, card6), card4, card6
FROM (SELECT DISTINCT card4, card6 FROM gold_features) t;

INSERT INTO dim_device (device_key, device_type, device_info)
SELECT ROW_NUMBER() OVER (ORDER BY device_type, device_info), device_type, device_info
FROM (SELECT DISTINCT device_type, device_info FROM gold_features) t;

INSERT INTO fact_transactions
SELECT g.transaction_id, p.product_key, c.card_key, d.device_key,
       g.txn_day, g.txn_hour, g.txn_dow,
       g.transaction_amt, g.amt_log, g.has_identity, g.email_match,
       g.is_fraud, g.dataset
FROM gold_features g
JOIN dim_product p ON g.product_cd = p.product_cd
JOIN dim_card c    ON g.card4 = c.card4 AND g.card6 = c.card6
JOIN dim_device d  ON g.device_type = d.device_type AND g.device_info = d.device_info;
"""
#adding foreign key constraints and indexes to fact_transactions table
FK_SQL = """
ALTER TABLE fact_transactions DROP CONSTRAINT IF EXISTS fk_fact_product;
ALTER TABLE fact_transactions DROP CONSTRAINT IF EXISTS fk_fact_card;
ALTER TABLE fact_transactions DROP CONSTRAINT IF EXISTS fk_fact_device;

ALTER TABLE fact_transactions
    ADD CONSTRAINT fk_fact_product FOREIGN KEY (product_key) REFERENCES dim_product (product_key);
ALTER TABLE fact_transactions
    ADD CONSTRAINT fk_fact_card FOREIGN KEY (card_key) REFERENCES dim_card (card_key);
ALTER TABLE fact_transactions
    ADD CONSTRAINT fk_fact_device FOREIGN KEY (device_key) REFERENCES dim_device (device_key);

CREATE INDEX IF NOT EXISTS idx_fact_product ON fact_transactions (product_key);
CREATE INDEX IF NOT EXISTS idx_fact_card    ON fact_transactions (card_key);
CREATE INDEX IF NOT EXISTS idx_fact_device  ON fact_transactions (device_key);
"""

if __name__ == "__main__":
    init_tables()

    df = pd.read_parquet(GOLD, columns=COLS)
    df["isFraud"] = df["isFraud"].astype("Int64")
    rows_in = len(df)

    buf = io.StringIO()
    df.to_csv(buf, index=False, header=False, na_rep="")
    buf.seek(0)

    conn = get_connection()
    cur = conn.cursor()
    try:
        cur.execute(SETUP_SQL)
        cur.copy_expert(
            "COPY gold_features FROM STDIN WITH (FORMAT csv, NULL '')", buf
        )
        cur.execute(WAREHOUSE_SQL)
        cur.execute(FK_SQL)
        cur.execute("SELECT COUNT(*) FROM fact_transactions")
        rows_out = cur.fetchone()[0]
        conn.commit()

        print("Gold rows:", rows_in, "| fact_transactions rows:", rows_out)
        if rows_in == rows_out:
            log_stage("warehouse", "success", rows_in, rows_out)
        else:
            log_stage("warehouse", "failed", rows_in, rows_out, "row count mismatch")

    except Exception as e:
        conn.rollback()
        log_stage("warehouse", "failed", rows_in, None, str(e)[:500])
        raise

    finally:
        cur.close()
        conn.close()