import sys

from src.database.connection import get_connection
from src.database.pipeline_log import init_tables, log_stage

CHECKS = [
    ("dq_null_amounts",
     "SELECT COUNT(*) FROM fact_transactions WHERE transaction_amt IS NULL",
     lambda v: v == 0),
    ("dq_negative_amounts",
     "SELECT COUNT(*) FROM fact_transactions WHERE transaction_amt <= 0",
     lambda v: v == 0),
    ("dq_train_fraud_rate_pct",
     "SELECT ROUND(AVG(is_fraud) * 100, 2) FROM fact_transactions WHERE dataset = 'train'",
     lambda v: 2 <= v <= 5),
    ("dq_test_has_no_labels",
     "SELECT COUNT(is_fraud) FROM fact_transactions WHERE dataset = 'test'",
     lambda v: v == 0),
    ("dq_fact_matches_gold",
     "SELECT (SELECT COUNT(*) FROM fact_transactions) - (SELECT COUNT(*) FROM gold_features)",
     lambda v: v == 0),
]

if __name__ == "__main__":
    init_tables()
    conn = get_connection()
    cur = conn.cursor()
    any_failed = False

    for name, sql, is_ok in CHECKS:
        cur.execute(sql)
        value = float(cur.fetchone()[0])
        if is_ok(value):
            log_stage(name, "success", error=f"value={value}")
            print("PASS", name, value)
        else:
            log_stage(name, "failed", error=f"value={value}")
            print("FAIL", name, value)
            any_failed = True

    cur.close()
    conn.close()
    if any_failed:
        sys.exit(1)