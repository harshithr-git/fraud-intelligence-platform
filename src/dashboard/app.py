import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(ROOT))

import pandas as pd
import plotly.express as px
import psycopg2
import streamlit as st

from src.database.connection import get_connection

st.set_page_config(page_title="Pipeline Monitor", layout="wide")


def get_conn():
    # Cloud: use the secret. Local: use your existing .env connection.
    try:
        if "db_url" in st.secrets:
            return psycopg2.connect(st.secrets["db_url"])
    except Exception:
        pass
    return get_connection()


@st.cache_data(ttl=600)
def query(sql):
    conn = get_conn()
    cur = conn.cursor()
    cur.execute(sql)
    cols = [c[0] for c in cur.description]
    rows = cur.fetchall()
    cur.close()
    conn.close()
    return pd.DataFrame(rows, columns=cols)

STAGES = ["bronze", "silver", "gold", "warehouse"]

st.title("Fraud Detection Platform - Pipeline Monitor")
if st.button("Refresh"):
    st.cache_data.clear()

latest = query("""
    SELECT DISTINCT ON (stage) stage, status, run_time, rows_in, rows_out, error_message
    FROM pipeline_log
    ORDER BY stage, id DESC
""")

# 1. Stage status cards
st.subheader("Latest run per stage")
cols = st.columns(len(STAGES))
for col, stage in zip(cols, STAGES):
    row = latest[latest["stage"] == stage]
    if row.empty:
        col.metric(stage.upper(), "not run")
    else:
        r = row.iloc[0]
        label = "SUCCESS" if r["status"] == "success" else "FAILED"
        col.metric(stage.upper(), label, f"{r['rows_out']:,} rows" if pd.notna(r["rows_out"]) else "")
        col.caption(f"Last run: {r['run_time']:%Y-%m-%d %H:%M}")

# 2. Row counts through the pipeline
st.subheader("Records per stage")
counts = latest[latest["stage"].isin(STAGES)].dropna(subset=["rows_out"])
if not counts.empty:
    fig = px.bar(counts, x="stage", y="rows_out", text="rows_out",
                 category_orders={"stage": STAGES})
    st.plotly_chart(fig, use_container_width=True)

# 3. Data quality checks
st.subheader("Data quality checks")
dq = latest[latest["stage"].str.startswith("dq_")][["stage", "status", "error_message", "run_time"]]
dq = dq.rename(columns={"error_message": "value"})
st.dataframe(dq, use_container_width=True, hide_index=True)

# 4. Errors
st.subheader("Failed runs")
failed = query("""
    SELECT run_time, stage, error_message
    FROM pipeline_log
    WHERE status = 'failed' AND stage NOT LIKE 'dq_%'
    ORDER BY id DESC LIMIT 20
""")
if failed.empty:
    st.success("No failed pipeline runs.")
else:
    st.dataframe(failed, use_container_width=True, hide_index=True)

# 5. Run history
st.subheader("Run history")
history = query("""
    SELECT run_time, stage, status, rows_in, rows_out
    FROM pipeline_log
    WHERE stage NOT LIKE 'dq_%'
    ORDER BY id DESC LIMIT 50
""")
st.dataframe(history, use_container_width=True, hide_index=True)

# 6. Warehouse KPIs
st.subheader("Warehouse")
kpi = query("SELECT total, fraud_pct FROM kpi_summary").iloc[0]
c1, c2 = st.columns(2)
c1.metric("Train transactions", f"{int(kpi['total']):,}")
c2.metric("Train fraud rate", f"{kpi['fraud_pct']}%")

by_product = query("""
    SELECT product_cd, txns, fraud_pct
    FROM kpi_fraud_by_product
    ORDER BY fraud_pct DESC
""")
st.plotly_chart(px.bar(by_product, x="product_cd", y="fraud_pct", title="Fraud rate (%) by product"),
                use_container_width=True)

