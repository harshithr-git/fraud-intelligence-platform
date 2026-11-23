import csv
import sys
from pathlib import Path

# Project paths
PROJECT_ROOT = Path(__file__).resolve().parents[2]
RAW_DIR = PROJECT_ROOT / "data" / "raw"

# Make `src` importable when running this file directly
if str(PROJECT_ROOT) not in sys.path:
    sys.path.insert(0, str(PROJECT_ROOT))

from psycopg2 import sql

from src.database.connection import get_connection

# CSV filename -> PostgreSQL table name
FILES = {
    "train_transaction.csv": "raw_train_transactions",
    "train_identity.csv": "raw_train_identity",
    "test_transaction.csv": "raw_test_transactions",
    "test_identity.csv": "raw_test_identity",
}


def load_csv(conn, filename, table_name):
    file_path = RAW_DIR / filename

    if not file_path.exists():
        raise FileNotFoundError(f"File not found: {file_path}")

    print(f"\nLoading {filename}...")

    with open(file_path, "r", encoding="utf-8", newline="") as file:
        reader = csv.reader(file)
        columns = next(reader)

        if not columns:
            raise ValueError(f"No columns found in {filename}")

        # Create a raw table with every source column stored as TEXT
        column_definitions = sql.SQL(", ").join(
            sql.SQL("{} TEXT").format(sql.Identifier(column))
            for column in columns
        )

        with conn.cursor() as cur:
            cur.execute(
                sql.SQL("CREATE TABLE IF NOT EXISTS {} ({})").format(
                    sql.Identifier(table_name),
                    column_definitions
                )
            )

            # Initial-load approach: replace existing table contents
            cur.execute(
                sql.SQL("TRUNCATE TABLE {}").format(
                    sql.Identifier(table_name)
                )
            )

            copy_query = sql.SQL(
                "COPY {} ({}) FROM STDIN WITH (FORMAT CSV, HEADER TRUE)"
            ).format(
                sql.Identifier(table_name),
                sql.SQL(", ").join(
                    sql.Identifier(column) for column in columns
                )
            )

            file.seek(0)
            cur.copy_expert(copy_query.as_string(conn), file)

            cur.execute(
                sql.SQL("SELECT COUNT(*) FROM {}").format(
                    sql.Identifier(table_name)
                )
            )
            row_count = cur.fetchone()[0]

    conn.commit()
    print(f"Imported {row_count:,} rows into {table_name}")


def main():
    conn = get_connection()

    try:
        for filename, table_name in FILES.items():
            load_csv(conn, filename, table_name)

        print("\nAll four IEEE-CIS files imported successfully!")

    except Exception:
        conn.rollback()
        raise

    finally:
        conn.close()


if __name__ == "__main__":
    main()