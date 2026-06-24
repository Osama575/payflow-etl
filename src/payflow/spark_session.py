"""SparkSession builder with the configs that actually matter for this workload."""

from pyspark.sql import SparkSession


def build_session(app_name: str, shuffle_partitions: int = 200) -> SparkSession:
    """Build a tuned session. Defaults are starting points; tune from the data."""
    builder = (
        SparkSession.builder.appName(app_name)

        # Delta: turns plain parquet into ACID tables (schema enforcement, MERGE,
        # time travel). Time travel is what the incident recovery relies on.
        .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
        .config(
            "spark.sql.catalog.spark_catalog",
            "org.apache.spark.sql.delta.catalog.DeltaCatalog",
        )

        # Adaptive Query Execution: replan from real shuffle stats at runtime.
        # Coalesces tiny partitions, flips sort-merge to broadcast joins, and
        # splits skewed partitions (handles the common skew case without salting).
        .config("spark.sql.adaptive.enabled", "true")
        .config("spark.sql.adaptive.coalescePartitions.enabled", "true")
        .config("spark.sql.adaptive.skewJoin.enabled", "true")

        # The default of 200 is wrong for most datasets. Set an upper bound and let
        # AQE coalesce it down.
        .config("spark.sql.shuffle.partitions", str(shuffle_partitions))

        # Broadcast the small merchant dimension instead of shuffling the big
        # transaction side. Threshold raised so the planner reliably picks it.
        .config("spark.sql.autoBroadcastJoinThreshold", str(200 * 1024 * 1024))
    )
    return builder.getOrCreate()
