"""
Data quality gates.

The point of this module: structural checks aren't enough, you also need semantic
ones. The FX incident passed every structural check (rates present, typed, non
null) and still corrupted settlement, because a near-zero rate is well-formed and
wrong at the same time. validate_fx_rates is the fix.

Bad rows are never silently dropped and a few bad records never fail the job. Each
gate splits input into clean and quarantined; clean rows continue, quarantined rows
go to a side table and alert. The pipeline stays up and every bad record is kept.
"""

from dataclasses import dataclass
from pyspark.sql import DataFrame, functions as F


@dataclass
class QualitySplit:
    """What a gate returns: rows that passed, rows that were quarantined."""
    clean: DataFrame
    quarantined: DataFrame


def split_on(df: DataFrame, condition, reason: str) -> QualitySplit:
    """Split on a predicate. Rows that fail it get tagged with a reason."""
    clean = df.filter(condition)
    bad = df.filter(~condition).withColumn("quarantine_reason", F.lit(reason))
    return QualitySplit(clean=clean, quarantined=bad)


def validate_transactions(df: DataFrame) -> QualitySplit:
    """Structural checks: keys present, sane amount/currency, no future events."""
    structural_ok = (
        F.col("transaction_id").isNotNull()
        & F.col("merchant_id").isNotNull()
        & (F.col("amount") > 0)
        & (F.col("currency").rlike("^[A-Z]{3}$"))         # ISO 4217 shape
        & (F.col("event_time") <= F.current_timestamp())  # nothing future-dated
    )
    return split_on(df, structural_ok, reason="failed_structural_validation")


def validate_fx_rates(
    df: DataFrame,
    previous_rates: DataFrame,
    max_deviation_pct: float = 10.0,
) -> QualitySplit:
    """
    Semantic check on the FX feed (the incident fix).

    A rate can be present, a valid double, and non-null, and still be wrong: a
    provider outage returned stale near-zero rates that passed structural checks
    and corrupted every GBP-normalised figure downstream.

    Sanity bound: reject a rate that moves more than the threshold from the last
    accepted rate for that pair. A >10% intra-hour move for these pairs is a data
    fault, not a market move. Rejected rates aren't used; enrichment falls back to
    last known-good, which beats settling on a corrupt rate.
    """
    joined = df.alias("new").join(
        previous_rates.alias("prev"),
        on="currency_pair",
        how="left",
    )

    deviation = (
        F.abs(F.col("new.rate") - F.col("prev.rate")) / F.col("prev.rate") * 100.0
    )

    semantic_ok = (
        F.col("new.rate").isNotNull()
        & (F.col("new.rate") > 0)
        # no baseline yet (first load) -> accept; otherwise bound the move
        & (F.col("prev.rate").isNull() | (deviation <= F.lit(max_deviation_pct)))
    )

    return split_on(
        joined.select("new.*"),
        semantic_ok,
        reason=f"fx_rate_deviation_gt_{max_deviation_pct}pct",
    )
