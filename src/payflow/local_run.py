"""
Local end-to-end runner.

Runs the real transform functions against the synthetic landing files and walks
the FX incident in three stages: healthy, incident, then detect and recover.

  pip install -r requirements.txt   (delta fetches its jars from Maven on first run)
  python tools/generate_data.py     (make the landing files first)
  python -m payflow.local_run

Expected numbers (seed 42, same with Faker on or off):
  raw 5150 -> quarantined 50 -> deduped 5000 (100 dupes removed)
  healthy settlement   GBP 817,666.31
  corrupted (bad FX)   GBP 316,414.74   (~61% understated)
  skew: top 3 merchants ~70% of volume
"""

import os
import shutil
from datetime import datetime, timedelta, timezone

from pyspark.sql import functions as F
from delta import configure_spark_with_delta_pip
from pyspark.sql import SparkSession

from payflow import security, silver, gold
from payflow.quality import validate_transactions, validate_fx_rates

DATA = os.path.join(os.path.dirname(__file__), "..", "..", "data")
LANDING = os.path.join(DATA, "landing")
LAKE = os.path.join(DATA, "lake")
SILVER_PATH = os.path.join(LAKE, "silver_transactions")
GOLD_PATH = os.path.join(LAKE, "gold_settlement")


def local_session() -> SparkSession:
    """Local Spark + Delta. configure_spark_with_delta_pip wires the jars."""
    builder = (
        SparkSession.builder.appName("payflow-local-demo")
        .master("local[*]")
        .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
        .config("spark.sql.catalog.spark_catalog",
                "org.apache.spark.sql.delta.catalog.DeltaCatalog")
        .config("spark.sql.adaptive.enabled", "true")
        .config("spark.sql.shuffle.partitions", "8")  # tiny local data
        # UTC so the daily to_date filter matches run_date on any machine
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.ui.showConsoleProgress", "false")
    )
    return configure_spark_with_delta_pip(builder).getOrCreate()


def read_landing(spark):
    """Local files standing in for Kafka/CDC/API/S3 (see bronze.py)."""
    txns = (
        spark.read.json(os.path.join(LANDING, "transactions"))
        .withColumn("event_time", F.to_timestamp("event_time"))
        .withColumn("amount", F.col("amount").cast("double"))
    )
    # PCI minimisation at the edge: drop cvv, tokenise pan
    txns = security.minimise_pci_scope(txns)

    merchants = (
        spark.read.option("header", "true").csv(os.path.join(LANDING, "merchants"))
    )

    def read_fx(name):
        return (
            spark.read.json(os.path.join(LANDING, "fx", name))
            .selectExpr("pair as currency_pair", "cast(rate as double) rate")
        )

    return txns, merchants, read_fx


def to_silver(spark, txns):
    """Validate, quarantine the bad rows, dedup MERGE into Silver."""
    split = validate_transactions(txns)
    quarantined = split.quarantined.count()
    silver.deduplicate_and_upsert(spark, split.clean, SILVER_PATH)
    silver_df = spark.read.format("delta").load(SILVER_PATH)
    return silver_df, quarantined


def settle(spark, silver_df, merchants, fx_df, run_date):
    enriched = silver.enrich_with_fx_and_merchant(silver_df, fx_df, merchants)
    report = gold.build_settlement_report(enriched, run_date)
    report.write.format("delta").mode("overwrite").save(GOLD_PATH)
    total = spark.read.format("delta").load(GOLD_PATH) \
        .agg(F.sum("gross_settlement_gbp")).collect()[0][0]
    return total


def main():
    if os.path.exists(LAKE):
        shutil.rmtree(LAKE)  # clean slate
    spark = local_session()
    spark.sparkContext.setLogLevel("ERROR")
    run_date = (datetime.now(timezone.utc) - timedelta(days=1)).date().isoformat()

    txns, merchants, read_fx = read_landing(spark)
    fx_good = read_fx("fx_rates_good.json")
    fx_bad = read_fx("fx_rates_bad.json")
    fx_prev = read_fx("fx_rates_previous.json")

    silver_df, quarantined = to_silver(spark, txns)
    raw = txns.count()
    deduped = silver_df.count()

    print("\n================ PIPELINE HEALTH ================")
    print(f"raw rows            : {raw}")
    print(f"quarantined (bad)   : {quarantined}")
    print(f"deduped Silver rows : {deduped}")

    # stage 1: healthy run with good FX -> Gold version 0
    good_total = settle(spark, silver_df, merchants, fx_good, run_date)
    print("\n================ ACT 1: HEALTHY ================")
    print(f"settlement total    : GBP {good_total:,.2f}   <-- expected ~817,666.31")

    # stage 2: the incident. bad FX, no semantic gate -> Gold version 1, corrupted
    bad_total = settle(spark, silver_df, merchants, fx_bad, run_date)
    print("\n================ ACT 2: THE INCIDENT ================")
    print(f"settlement total    : GBP {bad_total:,.2f}   <-- corrupted, ~61% low")
    print("finance reports the wrong number. structural checks all passed.")

    # stage 3: the semantic gate rejects the bad rates; time-travel back to v0
    fx_split = validate_fx_rates(fx_bad, previous_rates=fx_prev, max_deviation_pct=10.0)
    rejected = fx_split.quarantined.count()
    recovered = spark.read.format("delta").option("versionAsOf", 0).load(GOLD_PATH) \
        .agg(F.sum("gross_settlement_gbp")).collect()[0][0]
    print("\n================ ACT 3: DETECT + RECOVER ================")
    print(f"FX rates quarantined by semantic gate : {rejected}")
    print(f"recovered total via Delta time travel : GBP {recovered:,.2f}")
    print("lesson: quality gates need semantic checks, not just structural ones.\n")

    spark.stop()


if __name__ == "__main__":
    main()
