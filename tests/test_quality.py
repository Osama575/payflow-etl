"""Tests for the quality gates: structural validation and the FX semantic gate."""
from datetime import datetime, timedelta, timezone
from payflow.quality import validate_transactions, validate_fx_rates


def _txn_rows(spark):
    now = datetime.now(timezone.utc)
    return spark.createDataFrame([
        ("t1", "MER1", 10.0, "GBP", now - timedelta(hours=1)),   # good
        ("t2", "MER1", -5.0, "GBP", now - timedelta(hours=1)),   # neg amount -> bad
        ("t3", None,   10.0, "GBP", now - timedelta(hours=1)),   # null merchant -> bad
        ("t4", "MER1", 10.0, "GBP", now + timedelta(days=1)),    # future -> bad
    ], ["transaction_id", "merchant_id", "amount", "currency", "event_time"])


def test_structural_validation_splits_clean_and_bad(spark):
    split = validate_transactions(_txn_rows(spark))
    assert split.clean.count() == 1            # only t1 survives
    assert split.quarantined.count() == 3      # t2, t3, t4 quarantined
    reasons = {r["quarantine_reason"] for r in split.quarantined.collect()}
    assert reasons == {"failed_structural_validation"}


def test_fx_semantic_gate_rejects_insane_rate(spark):
    prev = spark.createDataFrame(
        [("USD/GBP", 0.79), ("EUR/GBP", 0.85)], ["currency_pair", "rate"])
    incoming = spark.createDataFrame(
        [("USD/GBP", 0.00001),   # the incident: near-zero -> must be rejected
         ("EUR/GBP", 0.86)],     # normal small move -> accepted
        ["currency_pair", "rate"])
    split = validate_fx_rates(incoming, previous_rates=prev, max_deviation_pct=10.0)
    clean = {r["currency_pair"] for r in split.clean.collect()}
    bad = {r["currency_pair"] for r in split.quarantined.collect()}
    assert clean == {"EUR/GBP"}
    assert bad == {"USD/GBP"}
