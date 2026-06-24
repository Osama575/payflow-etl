"""
Print the output of each stage: landing, security, quarantine, Silver, Gold, and
the Delta version history that makes time-travel recovery work. Run after demo.ps1.
Read-only.
"""

import os
from pyspark.sql import functions as F, SparkSession
from delta import configure_spark_with_delta_pip

from payflow import security
from payflow.quality import validate_transactions

DATA = os.path.join(os.path.dirname(__file__), "..", "data")
LANDING = os.path.join(DATA, "landing")
LAKE = os.path.join(DATA, "lake")
SILVER = os.path.join(LAKE, "silver_transactions")
GOLD = os.path.join(LAKE, "gold_settlement")


def session():
    b = (
        SparkSession.builder.master("local[*]")
        .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
        .config("spark.sql.catalog.spark_catalog",
                "org.apache.spark.sql.delta.catalog.DeltaCatalog")
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.sql.shuffle.partitions", "8")
        .config("spark.ui.showConsoleProgress", "false")
    )
    return configure_spark_with_delta_pip(b).getOrCreate()


def header(t):
    print("\n" + "=" * 70 + f"\n{t}\n" + "=" * 70)


def main():
    spark = session()
    spark.sparkContext.setLogLevel("ERROR")

    # landing: raw, as received
    header("STAGE 0  LANDING  (raw files, stand-in for Kafka/CDC/API/S3)")
    raw = spark.read.json(os.path.join(LANDING, "transactions"))
    print(f"transactions landed : {raw.count()} rows (incl. dupes + bad)")
    print("one raw transaction (pan/cvv still present here):")
    raw.select("transaction_id", "merchant_id", "amount", "currency", "pan", "cvv") \
        .show(1, truncate=False)

    # security: PCI minimisation at the edge
    header("STAGE 1  SECURITY  (drop cvv, tokenise pan)")
    secured = security.minimise_pci_scope(
        raw.withColumn("event_time", F.to_timestamp("event_time"))
           .withColumn("amount", F.col("amount").cast("double"))
    )
    print("cvv dropped, pan -> card_token + card_last4:")
    secured.select("transaction_id", "card_token", "card_last4").show(2, truncate=False)

    # quarantine: the bad rows and why
    header("STAGE 2  QUARANTINE  (rows that failed structural validation)")
    split = validate_transactions(secured)
    q = split.quarantined
    print(f"quarantined rows : {q.count()}")
    print("why:")
    q.withColumn(
        "why",
        F.when(F.col("merchant_id").isNull(), "null_merchant")
         .when(F.col("amount") <= 0, "neg_or_zero_amount")
         .when(F.col("event_time") > F.current_timestamp(), "future_time")
         .otherwise("other"),
    ).groupBy("why").count().show(truncate=False)

    # silver: validated + deduplicated
    header("STAGE 3  SILVER  (validated, deduplicated Delta table)")
    silver = spark.read.format("delta").load(SILVER)
    n = silver.count()
    distinct = silver.select("transaction_id").distinct().count()
    print(f"silver rows : {n}   distinct transaction_id : {distinct}   "
          f"(equal means no duplicates)")
    silver.select("transaction_id", "merchant_id", "amount", "currency").show(3, truncate=False)

    # gold: settlement + skew
    header("STAGE 4  GOLD  (daily settlement, per merchant)")
    gold = spark.read.format("delta").load(GOLD)
    total = gold.agg(F.round(F.sum("gross_settlement_gbp"), 2)).collect()[0][0]
    print(f"settlement total : GBP {total:,.2f}")
    print("top merchants by settled volume (the skew):")
    top = gold.orderBy(F.col("gross_settlement_gbp").desc())
    top.select("merchant_id", "merchant_name", "txn_count", "gross_settlement_gbp") \
       .show(5, truncate=False)
    top3 = top.limit(3).agg(F.sum("gross_settlement_gbp")).collect()[0][0]
    print(f"top 3 merchants = GBP {top3:,.2f}  ({top3/total*100:.0f}% of total)")

    # delta history: what makes time travel possible
    header("STAGE 5  DELTA HISTORY  (Gold table versions = time travel)")
    from delta.tables import DeltaTable
    DeltaTable.forPath(spark, GOLD).history() \
        .select("version", "timestamp", "operation").show(truncate=False)
    print("recovery reads an earlier version:  .option('versionAsOf', 0)")

    spark.stop()


if __name__ == "__main__":
    main()
