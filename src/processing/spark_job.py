import uuid
from pathlib import Path

from pyspark.sql import SparkSession, functions as F

# Project root = two levels above src/processing/spark_job.py
ROOT = Path(__file__).resolve().parents[2]
RAW_DIR = ROOT / "data" / "raw"
BRONZE_DIR = ROOT / "data" / "bronze"

FILES = [
    "train_transaction",
    "train_identity",
    "test_transaction",
    "test_identity",
]  # sample_submission.csv stays in Raw


def main():
    spark = (
        SparkSession.builder
        .appName("bronze_ingestion")
        .master("local[*]")
        .config("spark.driver.memory", "3g")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("WARN")

    batch_id = uuid.uuid4().hex[:8]
    results = []

    i = 0
    while i < len(FILES):
        name = FILES[i]
        src = RAW_DIR / f"{name}.csv"
        dst = BRONZE_DIR / name

        print(f"\n[{i + 1}/{len(FILES)}] Ingesting {src.name} ...")

        df = spark.read.csv(str(src), header=True, inferSchema=True)

        df = (
            df.withColumn("ingestion_ts", F.current_timestamp())
              .withColumn("source_file", F.lit(src.name))
              .withColumn("batch_id", F.lit(batch_id))
        )

        raw_count = df.count()
        df.write.mode("overwrite").parquet(str(dst))

        # Bronze validation: read back and compare
        bronze_count = spark.read.parquet(str(dst)).count()
        status = "OK" if raw_count == bronze_count else "MISMATCH"
        results.append((name, raw_count, bronze_count, status))

        i += 1

    print(f"\nBatch ID: {batch_id}")
    print(f"{'file':<20}{'raw':>10}{'bronze':>10}  status")
    j = 0
    while j < len(results):
        n, r, b, s = results[j]
        print(f"{n:<20}{r:>10}{b:>10}  {s}")
        j += 1

    spark.stop()


if __name__ == "__main__":
    main()