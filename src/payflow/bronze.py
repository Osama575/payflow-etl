"""
Bronze layer: raw, immutable ingestion.

Stores data as received, no business logic. It's the audit trail and the replay
source, so reprocessing starts here instead of from source systems that may no
longer hold the data.

Each source uses an ingestion strategy that fits how it changes:
  core transactions  -> Debezium CDC on Kafka (stream)
  partner events     -> Kafka stream, schema governed by registry
  FX rates           -> hourly batch pull (low volume)
  merchant reference -> weekly batch (small, slow-changing, broadcastable)
"""

from pyspark.sql import SparkSession, DataFrame, functions as F


def ingest_transactions_stream(spark: SparkSession, kafka_bootstrap: str) -> DataFrame:
    """
    Core transactions as Debezium CDC messages on Kafka.

    Card data is tokenised at this edge (security.minimise_pci_scope) before
    anything hits Bronze, so the raw PAN never persists and CVV is dropped. Doing
    it here keeps the whole lake out of PCI cardholder-data scope.

    CDC over a nightly extract: a nightly extract loses intra-day changes and stops
    scaling once the table is big (it re-reads everything). CDC ships only changes.

    No business parsing here. Bronze lands the raw payload plus Kafka metadata;
    parsing and validation happen at the Bronze->Silver boundary.
    """
    return (
        spark.readStream.format("kafka")
        .option("kafka.bootstrap.servers", kafka_bootstrap)
        .option("subscribe", "payflow.public.transactions")  # Debezium topic
        .option("startingOffsets", "latest")
        # backpressure: cap how much each micro-batch pulls so a post-outage
        # backlog can't pull one huge batch that OOMs the cluster.
        .option("maxOffsetsPerTrigger", 500_000)
        .load()
        # land raw: value, key, and the kafka coordinates for replay
        .select(
            F.col("value").cast("string").alias("raw_payload"),
            F.col("key").cast("string").alias("kafka_key"),
            F.col("topic"),
            F.col("partition"),
            F.col("offset"),
            F.col("timestamp").alias("kafka_ingest_time"),
            F.current_timestamp().alias("bronze_ingest_time"),
        )
    )


def write_bronze_stream(df: DataFrame, table_path: str, checkpoint_path: str):
    """
    Write a streaming source to a Bronze Delta table.

    checkpointLocation gives Structured Streaming its fault tolerance: it records
    committed Kafka offsets, so a restart resumes instead of reprocessing or
    skipping. That's half of exactly-once; the other half is the MERGE in silver.

    mergeSchema is safe here because Bronze is a raw landing zone and new source
    columns are worth capturing. Strict enforcement happens at Silver, where
    business meaning matters (see silver.enforce_schema_policy).
    """
    return (
        df.writeStream.format("delta")
        .option("checkpointLocation", checkpoint_path)
        .option("mergeSchema", "true")
        .outputMode("append")
        .start(table_path)
    )


def ingest_fx_batch(spark: SparkSession, source_path: str) -> DataFrame:
    """Hourly FX pull. Low volume, so a plain batch read is fine."""
    return (
        spark.read.json(source_path)
        .select(
            F.col("pair").alias("currency_pair"),
            F.col("rate").cast("double"),
            F.col("as_of").cast("timestamp").alias("rate_time"),
            F.current_timestamp().alias("bronze_ingest_time"),
        )
    )


def ingest_merchants_batch(spark: SparkSession, source_path: str) -> DataFrame:
    """Weekly merchant reference. Small and slow-changing, so it gets broadcast."""
    return (
        spark.read.option("header", "true").csv(source_path)
        .select(
            F.col("merchant_id"),
            F.col("merchant_name"),
            F.col("merchant_category"),
            F.col("settlement_account"),
            F.current_timestamp().alias("bronze_ingest_time"),
        )
    )
