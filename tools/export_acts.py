"""
Export the pipeline outputs as openable CSVs, grouped by act:

  data/exports/
    act1_healthy/            settlement with good FX            (GBP ~817,666.32)
    act2_incident/           settlement with the bad FX batch   (GBP ~316,414.73)
    act3_detect_recover/     FX gate verdicts + recovered settlement
    supporting/              Silver table + the 50 quarantined transactions
    summary.csv              the three totals side by side

Each file is a single clean CSV (not a Spark part-folder), written from collected
rows so it opens in an editor or spreadsheet. Reads the Delta lake from demo.ps1
for the settlements (so the exports match the real run and its versions) and runs
the real quality functions for the detect/recover evidence. Run after demo.ps1.
"""

import csv
import os
import shutil

from pyspark.sql import functions as F, SparkSession
from delta import configure_spark_with_delta_pip
from delta.tables import DeltaTable

from payflow import security, silver as silver_mod, gold
from payflow.quality import validate_transactions, validate_fx_rates

DATA = os.path.join(os.path.dirname(__file__), "..", "data")
LANDING = os.path.join(DATA, "landing")
LAKE = os.path.join(DATA, "lake")
SILVER = os.path.join(LAKE, "silver_transactions")
GOLD = os.path.join(LAKE, "gold_settlement")
EXPORTS = os.path.join(DATA, "exports")

FX_MAX_DEVIATION_PCT = 10.0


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


def write_csv(df, rel_path, order_by=None):
    """Collect a small DataFrame and write one clean CSV at data/exports/<rel_path>."""
    if order_by is not None:
        df = df.orderBy(order_by)
    cols = df.columns
    rows = df.collect()
    full = os.path.join(EXPORTS, rel_path)
    os.makedirs(os.path.dirname(full), exist_ok=True)
    with open(full, "w", newline="", encoding="utf-8") as f:
        w = csv.writer(f)
        w.writerow(cols)
        for r in rows:
            w.writerow(["" if r[c] is None else r[c] for c in cols])
    total = None
    if "gross_settlement_gbp" in cols:
        total = sum((r["gross_settlement_gbp"] or 0) for r in rows)
    return len(rows), total


def read_fx(spark, name):
    return (spark.read.json(os.path.join(LANDING, "fx", name))
            .selectExpr("pair as currency_pair", "cast(rate as double) rate"))


def main():
    spark = session()
    spark.sparkContext.setLogLevel("ERROR")
    if os.path.exists(EXPORTS):
        shutil.rmtree(EXPORTS)

    log = []

    # supporting: Silver + quarantined transactions
    silver = spark.read.format("delta").load(SILVER)
    n, _ = write_csv(
        silver.select("transaction_id", "merchant_id", "amount", "currency", "event_time"),
        "supporting/silver_transactions.csv", order_by="transaction_id")
    log.append(("supporting/silver_transactions.csv", n, None))

    raw = (spark.read.json(os.path.join(LANDING, "transactions"))
           .withColumn("event_time", F.to_timestamp("event_time"))
           .withColumn("amount", F.col("amount").cast("double")))
    secured = security.minimise_pci_scope(raw)
    quarantined = validate_transactions(secured).quarantined
    q_view = quarantined.withColumn(
        "why",
        F.when(F.col("merchant_id").isNull(), "null_merchant")
         .when(F.col("amount") <= 0, "neg_or_zero_amount")
         .when(F.col("event_time") > F.current_timestamp(), "future_time")
         .otherwise("other"),
    ).select("transaction_id", "merchant_id", "amount", "currency",
             "event_time", "why", "quarantine_reason")
    n, _ = write_csv(q_view, "supporting/quarantined_transactions.csv", order_by="why")
    log.append(("supporting/quarantined_transactions.csv", n, None))

    # act 1: healthy settlement (Gold version 0, the pre-incident write)
    healthy = spark.read.format("delta").option("versionAsOf", 0).load(GOLD)
    n, total_healthy = write_csv(
        healthy.select("settlement_account", "merchant_id", "merchant_name",
                       "txn_count", "gross_settlement_gbp", "settlement_date"),
        "act1_healthy/settlement_healthy.csv",
        order_by=F.col("gross_settlement_gbp").desc())
    log.append(("act1_healthy/settlement_healthy.csv", n, total_healthy))

    # act 2: the incident (current Gold = the bad-FX write)
    incident = spark.read.format("delta").load(GOLD)
    n, total_incident = write_csv(
        incident.select("settlement_account", "merchant_id", "merchant_name",
                        "txn_count", "gross_settlement_gbp", "settlement_date"),
        "act2_incident/settlement_corrupted.csv",
        order_by=F.col("gross_settlement_gbp").desc())
    log.append(("act2_incident/settlement_corrupted.csv", n, total_incident))

    # act 3a: detect. the gate's verdict on every pair
    fx_bad = read_fx(spark, "fx_rates_bad.json")
    fx_prev = read_fx(spark, "fx_rates_previous.json")
    fx_eval = (
        fx_bad.alias("new")
        .join(fx_prev.alias("prev"), on="currency_pair", how="left")
        .withColumn(
            "deviation_pct",
            F.round(F.abs(F.col("new.rate") - F.col("prev.rate"))
                    / F.col("prev.rate") * 100.0, 4))
        .withColumn(
            "verdict",
            F.when(F.col("prev.rate").isNull(), "accepted_no_baseline")
             .when(F.col("deviation_pct") <= F.lit(FX_MAX_DEVIATION_PCT), "accepted")
             .otherwise("REJECTED"))
        .select(
            F.col("currency_pair"),
            F.col("new.rate").alias("incoming_rate"),
            F.col("prev.rate").alias("last_known_good_rate"),
            "deviation_pct", "verdict")
    )
    n, _ = write_csv(fx_eval, "act3_detect_recover/fx_rates_evaluated.csv",
                     order_by=F.col("deviation_pct").desc())
    rejected = fx_eval.filter(F.col("verdict") == "REJECTED").count()
    log.append((f"act3_detect_recover/fx_rates_evaluated.csv  ({rejected} REJECTED)",
                n, None))

    # act 3b: recover. re-settle with last-known-good rates (the gate's fallback).
    # comes out equal to the healthy figure / version 0.
    merchants = spark.read.option("header", "true").csv(os.path.join(LANDING, "merchants"))
    run_date = healthy.select("settlement_date").first()[0]
    recovered_df = gold.build_settlement_report(
        silver_mod.enrich_with_fx_and_merchant(silver, fx_prev, merchants), run_date)
    n, total_recovered = write_csv(
        recovered_df.select("settlement_account", "merchant_id", "merchant_name",
                            "txn_count", "gross_settlement_gbp", "settlement_date"),
        "act3_detect_recover/settlement_recovered.csv",
        order_by=F.col("gross_settlement_gbp").desc())
    log.append(("act3_detect_recover/settlement_recovered.csv", n, total_recovered))

    # summary
    summary_path = os.path.join(EXPORTS, "summary.csv")
    pct_low = (total_healthy - total_incident) / total_healthy * 100.0
    with open(summary_path, "w", newline="", encoding="utf-8") as f:
        w = csv.writer(f)
        w.writerow(["act", "fx_batch", "settlement_gbp", "vs_healthy", "note"])
        w.writerow(["1_healthy", "good", round(total_healthy, 2), "baseline",
                    "correct settlement"])
        w.writerow(["2_incident", "bad (stale near-zero)", round(total_incident, 2),
                    f"-{pct_low:.1f}%", "structurally valid, semantically wrong"])
        w.writerow(["3_recovered", "last-known-good (fallback)", round(total_recovered, 2),
                    "restored", f"{rejected} rates rejected by semantic gate"])

    # console report
    print("\nExported act-by-act CSVs to data/exports/:\n")
    for path, rows, total in log:
        t = f"   GBP {total:,.2f}" if total is not None else ""
        print(f"  {path:<58} {rows:>5} rows{t}")
    print(f"  {'summary.csv':<58}     3 rows")
    print(f"\n  ACT 1 healthy    : GBP {total_healthy:,.2f}")
    print(f"  ACT 2 incident   : GBP {total_incident:,.2f}   (-{pct_low:.1f}%)")
    print(f"  ACT 3 recovered  : GBP {total_recovered:,.2f}   ({rejected} FX rates rejected)")
    ok = abs(total_recovered - total_healthy) < 0.01
    print(f"\n  recovery matches healthy baseline to the penny: {ok}")
    spark.stop()


if __name__ == "__main__":
    main()
