"""Tests for the Silver transforms: idempotency, enrichment, schema policy."""
import os
import shutil
import tempfile
from datetime import datetime, timezone

import pytest
from payflow import silver
from payflow.silver import (
    enforce_schema_policy, SchemaContractViolation,
    enrich_with_fx_and_merchant, deduplicate_and_upsert,
)


def test_merge_is_idempotent(spark):
    """Running the same upsert twice shouldn't create duplicate rows."""
    now = datetime.now(timezone.utc)
    df = spark.createDataFrame(
        [("t1", "MER1", 10.0, "GBP", now)],
        ["transaction_id", "merchant_id", "amount", "currency", "event_time"])
    path = tempfile.mkdtemp() + "/silver"
    try:
        deduplicate_and_upsert(spark, df, path)
        deduplicate_and_upsert(spark, df, path)  # replay
        assert spark.read.format("delta").load(path).count() == 1
    finally:
        shutil.rmtree(os.path.dirname(path), ignore_errors=True)


def test_enrich_normalises_to_gbp(spark):
    txns = spark.createDataFrame(
        [("t1", "MER1", 100.0, "USD")],
        ["transaction_id", "merchant_id", "amount", "currency"])
    merchants = spark.createDataFrame(
        [("MER1", "Shop", "retail", "GB00X")],
        ["merchant_id", "merchant_name", "merchant_category", "settlement_account"])
    fx = spark.createDataFrame([("USD/GBP", 0.80)], ["currency_pair", "rate"])
    out = enrich_with_fx_and_merchant(txns, fx, merchants).collect()[0]
    assert out["amount_gbp"] == pytest.approx(80.0)   # 100 USD * 0.80


def test_schema_contract_blocks_breaking_change(spark):
    # amount as STRING instead of double is a breaking change -> must raise
    bad = spark.createDataFrame(
        [("t1", "MER1", "10.0", "GBP", datetime.now(timezone.utc))],
        ["transaction_id", "merchant_id", "amount", "currency", "event_time"])
    with pytest.raises(SchemaContractViolation):
        enforce_schema_policy(bad)
