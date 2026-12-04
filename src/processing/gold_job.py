from pathlib import Path

from pyspark.sql import SparkSession, functions as F

from src.database.pipeline_log import init_tables, log_stage

ROOT = Path(__file__).resolve().parents[2]
SILVER = ROOT / "data" / "silver"
GOLD = ROOT / "data" / "gold"

META = ["ingestion_ts", "source_file", "batch_id"]


def build_gold(spark):
    train = spark.read.parquet(str(SILVER / "silver_train")).withColumn("dataset", F.lit("train"))
    test = spark.read.parquet(str(SILVER / "silver_test")).withColumn("dataset", F.lit("test"))

    df = train.unionByName(test, allowMissingColumns=True)
    df = df.drop(*[c for c in META if c in df.columns])

    # time features
    df = df.withColumn("txn_day", F.floor(F.col("TransactionDT") / 86400).cast("int"))
    df = df.withColumn("txn_hour", (F.floor(F.col("TransactionDT") / 3600) % 24).cast("int"))
    df = df.withColumn("txn_dow", (F.col("txn_day") % 7).cast("int"))

    # amount features
    df = df.withColumn("amt_log", F.log1p(F.col("TransactionAmt")))

    # email feature: 1 = same domain, 0 = different, -1 = missing
    df = df.withColumn(
        "email_match",
        F.when(F.col("P_emaildomain").isNull() | F.col("R_emaildomain").isNull(), -1)
         .when(F.col("P_emaildomain") == F.col("R_emaildomain"), 1)
         .otherwise(0),
    )

    # fill missing text values
    text_cols = [c for c, t in df.dtypes if t == "string" and c != "dataset"]
    df = df.fillna("unknown", subset=text_cols)

    return df


if __name__ == "__main__":
    init_tables()
    spark = SparkSession.builder.appName("gold_job").getOrCreate()
    spark.sparkContext.setLogLevel("WARN")

    rows_in = None
    try:
        rows_in = (
            spark.read.parquet(str(SILVER / "silver_train")).count()
            + spark.read.parquet(str(SILVER / "silver_test")).count()
        )

        gold = build_gold(spark)
        gold.write.mode("overwrite").parquet(str(GOLD / "gold_features"))

        rows_out = spark.read.parquet(str(GOLD / "gold_features")).count()
        print("Silver rows:", rows_in, "| Gold rows:", rows_out)

        if rows_in == rows_out:
            log_stage("gold", "success", rows_in, rows_out)
        else:
            log_stage("gold", "failed", rows_in, rows_out, "row count mismatch")

    except Exception as e:
        log_stage("gold", "failed", rows_in, None, str(e)[:500])
        raise

    finally:
        spark.stop()