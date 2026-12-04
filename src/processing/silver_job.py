from pathlib import Path
from pyspark.sql import SparkSession, functions as F
from src.database.pipeline_log import init_tables, log_stage

ROOT = Path(__file__).resolve().parents[2]
BRONZE = ROOT / "data" / "bronze"
SILVER = ROOT / "data" / "silver"

META = ["ingestion_ts", "source_file", "batch_id"]


def clean_strings(df):
    """trim + lowercase text columns; turn '', 'nan', 'null' into real nulls"""
    skip = set(META) | {"TransactionID"}
    for f in df.schema.fields:
        if f.dataType.typeName() == "string" and f.name not in skip:
            c = F.lower(F.trim(F.col(f.name)))
            df = df.withColumn(
                f.name,
                F.when(c.isin("", "nan", "null"), None).otherwise(c),
            )
    return df


def build_silver(spark, split):
    txn = spark.read.parquet(str(BRONZE / f"{split}_transaction"))
    idn = spark.read.parquet(str(BRONZE / f"{split}_identity"))

    # test_identity uses id-01 style names; make them id_01 like train
    for c in idn.columns:
        if "-" in c:
            idn = idn.withColumnRenamed(c, c.replace("-", "_"))

    # identity metadata would clash with transaction metadata
    idn = idn.drop(*META).withColumn("has_identity", F.lit(1))

    df = txn.join(idn, "TransactionID", "left")
    df = df.withColumn("has_identity", F.coalesce(F.col("has_identity"), F.lit(0)))

    df = clean_strings(df)

    df = df.withColumn("event_day", (F.col("TransactionDT") / 86400).cast("int"))
    if "isFraud" in df.columns:
        df = df.withColumn("isFraud", F.col("isFraud").cast("int"))

    df = df.drop("source_file")  # keep batch_id + ingestion_ts for lineage

    out = SILVER / f"silver_{split}"
    df.write.mode("overwrite").parquet(str(out))
    return txn.count(), out


def validate(spark, split, bronze_rows, out):
    s = spark.read.parquet(str(out))
    n = s.count()
    distinct = s.select("TransactionID").distinct().count()
    pct = s.agg(F.avg("has_identity")).first()[0] * 100
    print(f"[{split}] bronze rows: {bronze_rows} | silver rows: {n} | distinct ids: {distinct}")
    print(f"[{split}] has_identity: {pct:.2f}%")
    assert n == bronze_rows, "row count changed"
    assert n == distinct, "TransactionID not unique"


if __name__ == "__main__":
    spark = SparkSession.builder.appName("silver_job").getOrCreate()
    for split in ["train", "test"]:
        bronze_rows, out = build_silver(spark, split)
        validate(spark, split, bronze_rows, out)

    init_tables()

    rows_in = (
        spark.read.parquet(str(BRONZE / "train_transaction")).count()
        + spark.read.parquet(str(BRONZE / "test_transaction")).count()
    )
    rows_out = (
        spark.read.parquet(str(SILVER / "silver_train")).count()
        + spark.read.parquet(str(SILVER / "silver_test")).count()
    )

    if rows_in == rows_out:
        log_stage("silver", "success", rows_in, rows_out)
    else:
        log_stage("silver", "failed", rows_in, rows_out, "row count mismatch")

    spark.stop()