"""
Gold layer: consumer-shaped outputs.

Two consumers, two SLAs, two code paths:
  settlement_report -> batch. correctness absolute, latency tolerance hours.
  fraud_features    -> stream. latency tolerance minutes, correctness looser.

Same Silver source. That split is why this is a hybrid and not pure streaming.
"""

from pyspark.sql import DataFrame, functions as F


def build_settlement_report(silver_txns: DataFrame, run_date: str) -> DataFrame:
    """
    Daily settlement for finance.

    Batch on purpose: finance needs it right, not fast. Running over the finalised
    Silver partition means every late row has landed and every duplicate is
    MERGE-resolved before we aggregate.

    Partitioned by settlement_date so queries prune to one day and a single bad day
    can be recomputed in isolation. That isolation is what makes the incident
    recovery cheap.
    """
    return (
        silver_txns.filter(F.to_date("event_time") == F.lit(run_date))
        .groupBy("settlement_account", "merchant_id", "merchant_name")
        .agg(
            F.count("transaction_id").alias("txn_count"),
            F.round(F.sum("amount_gbp"), 2).alias("gross_settlement_gbp"),
        )
        .withColumn("settlement_date", F.lit(run_date))
    )


def build_fraud_features_stream(silver_stream: DataFrame) -> DataFrame:
    """
    Near-real-time fraud features for the ML team.

    Stream on purpose: they need signal within minutes and can tolerate a slightly
    stale feature or a very-late event being dropped (watermark handles that
    upstream). Velocity over a short window is a standard fraud signal. The window
    plus watermark let Spark emit incrementally and drop state for closed windows
    so it doesn't grow unbounded.
    """
    return (
        silver_stream
        .groupBy(
            F.window("event_time", "5 minutes"),
            "merchant_id",
        )
        .agg(
            F.count("transaction_id").alias("txn_velocity_5m"),
            F.round(F.sum("amount_gbp"), 2).alias("volume_gbp_5m"),
            F.approx_count_distinct("transaction_id").alias("approx_unique_txns"),
        )
    )
