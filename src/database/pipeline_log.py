from datetime import datetime

from src.database.connection import get_connection


def init_tables():
    conn = get_connection()
    cur = conn.cursor()
    cur.execute("""
        CREATE TABLE IF NOT EXISTS pipeline_log (
            id SERIAL PRIMARY KEY,
            stage TEXT,
            status TEXT,
            run_time TIMESTAMP,
            rows_in BIGINT,
            rows_out BIGINT,
            error_message TEXT
        )
    """)
    conn.commit()
    cur.close()
    conn.close()


def log_stage(stage, status, rows_in=None, rows_out=None, error=None):
    conn = get_connection()
    cur = conn.cursor()
    cur.execute(
        """
        INSERT INTO pipeline_log (stage, status, run_time, rows_in, rows_out, error_message)
        VALUES (%s, %s, %s, %s, %s, %s)
        """,
        (stage, status, datetime.now(), rows_in, rows_out, error),
    )
    conn.commit()
    cur.close()
    conn.close()