import subprocess
import sys
import time
from pathlib import Path

import pyarrow.dataset as ds

from src.database.pipeline_log import init_tables, log_stage

ROOT = Path(__file__).resolve().parent

STAGES = [
    ("bronze", "src.processing.spark_job"),
    ("silver", "src.processing.silver_job"),
    ("gold", "src.processing.gold_job"),
    ("warehouse", "src.processing.load_gold_pg"),
    ("quality", "src.processing.quality_checks"),
]


def log_bronze():
    rows_in = 0
    rows_out = 0
    for name in ["train_transaction", "test_transaction", "train_identity", "test_identity"]:
        with open(ROOT / "data" / "raw" / f"{name}.csv", "rb") as f:
            rows_in += sum(1 for _ in f) - 1  # minus header
        rows_out += ds.dataset(str(ROOT / "data" / "bronze" / name)).count_rows()

    if rows_in == rows_out:
        log_stage("bronze", "success", rows_in, rows_out)
    else:
        log_stage("bronze", "failed", rows_in, rows_out, "row count mismatch")


if __name__ == "__main__":
    init_tables()
    total_start = time.time()

    for stage, module in STAGES:
        print(f"\n=== {stage.upper()} ===")
        start = time.time()
        result = subprocess.run([sys.executable, "-m", module], cwd=ROOT)

        if result.returncode != 0:
            log_stage(stage, "failed", error="stage crashed - see terminal")
            print(f"{stage} FAILED. Pipeline stopped.")
            sys.exit(1)

        if stage == "bronze":
            log_bronze()

        print(f"{stage} done in {round(time.time() - start)}s")

    print(f"\nPipeline finished in {round(time.time() - total_start)}s")