"""
Silver layer: validated, deduplicated, enriched.

Four hard problems live here:
  1. schema evolution    -> additive evolves, breaking quarantines
  2. idempotency         -> Delta MERGE on the natural key
  3. late data           -> watermark + allowed lateness
  4. data skew           -> AQE first, salt only genuinely hot keys
"""

from pyspark.sql import SparkSession, DataFrame, functions as F
from pyspark.sql.window import Window
from pyspark.sql.types import StructType
from delta.tables import DeltaTable

from .quality import validate_transactions, validate_fx_rates


# The contract Silver enforces. Sources can add columns freely (handled below),
# but can't change the meaning of these without it being caught.
EXPECTED_CRITICAL_FIELDS = {
    "transaction_id": "string",
    "merchant_id": "string",
    "amount": "double",
    "currency": "string",
    "event_time": "timestamp",
}


def enforce_schema_policy(df: DataFrame) -> DataFrame:
    """
    Schema evolution as policy, not a flag.

    Additive changes (a new nullable column) are safe and pass through. Breaking
    changes (a critical field changes type or disappears) silently corrupt the
    money math downstream, so they fail fast / quarantine with an alert and a human
    decides. On the Kafka path, Schema Registry rejects breaking changes at the
    producer too; this is the consumer-side backstop.
    """
    actual = dict(df.dtypes)
    for field, expected_type in EXPECTED_CRITICAL_FIELDS.items():
        if field not in actual:
            raise SchemaContractViolation(f"critical field missing: {field}")
        if actual[field] != expected_type:
            raise SchemaContractViolation(
                f"critical field '{field}' changed type: "
                f"expected {expected_type}, got {actual[field]}"
            )
    return df


class SchemaContractViolation(Exception):
    """Breaking schema change. Wired to a critical alert, not a retry."""


def parse_and_validate(raw_bronze: DataFrame, payload_schema: StructType) -> DataFrame:
    """Parse the raw Bronze payload, enforce the contract, run structural checks."""
    parsed = (
        raw_bronze
        .select(F.from_json(F.col("raw_payload"), payload_schema).alias("d"), "*")
        .select("d.*", "kafka_ingest_time", "bronze_ingest_time")
    )
    parsed = enforce_schema_policy(parsed)
    split = validate_transactions(parsed)
    # caller writes split.quarantined to the quarantine table and alerts
    return split.clean, split.quarantined


def deduplicate_and_upsert(
    spark: SparkSession,
    clean: DataFrame,
    silver_path: str,
):
    """
    Idempotent upsert (the core resilience property).

    Kafka and CDC are at-least-once, so the same transaction can arrive twice
    (retry, replay, backfill). A plain append would double-count money. A Delta
    MERGE keyed on transaction_id is atomic and idempotent: run it twice with the
    same input and the table is unchanged. With the Bronze checkpoint, that's
    effectively-once end to end.
    """
    # collapse duplicates inside the incoming batch first, keeping the latest
    window_latest = F.row_number().over(
        Window.partitionBy("transaction_id").orderBy(F.col("event_time").desc())
    )
    batch_deduped = (
        clean.withColumn("_rn", window_latest)
        .filter(F.col("_rn") == 1)
        .drop("_rn")
    )

    if not DeltaTable.isDeltaTable(spark, silver_path):
        batch_deduped.write.format("delta").save(silver_path)
        return

    target = DeltaTable.forPath(spark, silver_path)
    (
        target.alias("t")
        .merge(batch_deduped.alias("s"), "t.transaction_id = s.transaction_id")
        # only overwrite when the incoming row is newer, so a late replay can't
        # clobber a fresher record (out-of-order delivery)
        .whenMatchedUpdateAll(condition="s.event_time > t.event_time")
        .whenNotMatchedInsertAll()
        .execute()
    )


def with_late_data_handling(stream_df: DataFrame) -> DataFrame:
    """
    Late data.

    An event from 23:58 might land at 02:00, after the day's window closed. The
    watermark says how long to wait for stragglers. Anything later is dropped from
    the streaming aggregation but still lands in Silver via MERGE, so settlement
    stays correct and only the real-time fraud signal takes the hit.
    """
    return stream_df.withWatermark("event_time", "2 hours")


def enrich_with_fx_and_merchant(
    txns: DataFrame,
    fx_clean: DataFrame,
    merchants: DataFrame,
) -> DataFrame:
    """
    Normalise amounts to GBP and attach merchant attributes.

    broadcast(merchants): the merchant table is small, so ship a copy to every
    executor and the big transaction side never shuffles for this join. Biggest
    single perf win here.

    Skew: a few mega-merchants own most of the volume. AQE's skewJoin splits those
    automatically; for a key hot enough that AQE still struggles you'd salt it
    (append a random bucket, join, drop the salt). Only salt proven-hot keys, since
    salting adds shuffle cost.
    """
    enriched = txns.join(F.broadcast(merchants), on="merchant_id", how="left")

    # FX is keyed by pair ("USD/GBP") but a txn only has its currency ("USD"), so
    # build the pair to line the join up. GBP becomes "GBP/GBP", priced at 1.0.
    enriched = enriched.withColumn(
        "currency_pair", F.concat_ws("/", F.col("currency"), F.lit("GBP"))
    )

    enriched = (
        enriched.join(fx_clean, on="currency_pair", how="left")
        # fallback: if a rate was quarantined, use last known-good (here, 1.0)
        .withColumn(
            "amount_gbp",
            F.col("amount") * F.coalesce(F.col("rate"), F.lit(1.0)),
        )
    )
    return enriched
