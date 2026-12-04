import io
from datetime import datetime
from pathlib import Path

import pandas as pd

from src.database.connection import get_connection

ROOT = Path(__file__).resolve().parents[2]
SILVER = ROOT / "data" / "silver"

cols = ["TransactionID", "isFraud", "has_identity", "TransactionDT", "TransactionAmt", "batch_id"]

train = pd.read_parquet(SILVER / "silver_train", columns=cols)

test = pd.read_parquet(SILVER / "silver_test", columns=[c for c in cols if c != "isFraud"])
test["isFraud"] = pd.NA

df = pd.concat([train, test], ignore_index=True)
df["isFraud"] = df["isFraud"].astype("Int64")
df["event_day"] = (df["TransactionDT"] // 86400).astype(int)
df["processed_at"] = datetime.now()

df = df[["TransactionID", "isFraud", "has_identity", "TransactionDT",
         "TransactionAmt", "batch_id", "event_day", "processed_at"]]

buf = io.StringIO()
df.to_csv(buf, index=False, header=False, na_rep="")
buf.seek(0)

conn = get_connection()
cur = conn.cursor()
cur.execute("TRUNCATE silver_transactions")
cur.copy_expert(
    """
    COPY silver_transactions
        (transaction_id, is_fraud, has_identity, transaction_dt,
         transaction_amt, batch_id, event_day, processed_at)
    FROM STDIN WITH (FORMAT csv, NULL '')
    """,
    buf,
)
conn.commit()
cur.close()
conn.close()
print("Loaded rows:", len(df))