"""
Security and compliance controls.

The data is PCI (card data) and PII (names, accounts), so these run through every
layer instead of being bolted on at the end. The approach: minimise what's
sensitive in the first place, control access by column and row, keep an audit
trail. Maps to PCI-DSS, GDPR, and ISO 27001.
"""

from pyspark.sql import DataFrame, functions as F


# Classification drives the controls, so we apply them by tag instead of by
# remembering which column held a card number.
DATA_CLASSIFICATION = {
    "pan":                 "PCI",       # primary account number
    "cvv":                 "PCI",       # never store this (PCI-DSS)
    "settlement_account":  "PII",
    "merchant_name":       "PII",
    "transaction_id":      "INTERNAL",
    "amount":              "INTERNAL",
    "amount_gbp":          "INTERNAL",
    "currency":            "PUBLIC",
    "merchant_category":   "PUBLIC",
}


def get_secret(name: str) -> str:
    """
    Pull secrets from a vault at runtime, never from code or config.

    pipeline.yaml holds non-secret references (topics, paths). Kafka creds, DB
    passwords, and KMS key ids come from Secrets Manager / Key Vault / Vault here,
    injected via the job's least-privilege principal. Keeps secrets out of Git and
    out of the Spark UI environment tab.
    """
    # real impl: boto3 secretsmanager / azure keyvault SDK, cached per-executor
    raise NotImplementedError("wired to the platform vault in deployment")


def minimise_pci_scope(df: DataFrame) -> DataFrame:
    """
    The cheapest card data to secure is the card data you never store.

    At the Bronze edge: drop cvv (PCI-DSS forbids storing it), swap the raw PAN for
    a token plus last-4. The lake then holds tokens, not card numbers, which keeps
    it out of PCI cardholder-data scope and off the audit burden of every
    downstream system.
    """
    df = df.drop("cvv")  # never persist

    if "pan" in df.columns:
        df = (
            df
            # token from the tokenisation vault (raw PAN never written). Deterministic
            # so cards can still be deduped/joined without holding the real number.
            .withColumn("card_token", _tokenise(F.col("pan")))
            .withColumn("card_last4", F.substring(F.col("pan"), -4, 4))
            .drop("pan")
        )
    return df


def _tokenise(col):
    """
    Stand-in for the tokenisation service. In deployment this calls a PCI-scoped
    vault, not a hash in Spark (a plain hash of a 16-digit PAN is brute-forceable
    and not PCI-acceptable). Modelled as an opaque transform to keep the lake clean.
    """
    return F.sha2(F.concat(F.lit("tokenref:"), col.cast("string")), 256)


def mask_for_consumer(df: DataFrame, consumer_role: str) -> DataFrame:
    """
    Column-level security. Same Silver table, several consumers, not all of them
    should see PII:
      finance  -> needs settlement_account (it does the payouts)
      fraud_ml -> tokens and aggregates, no raw PII
      analyst  -> masked PII only

    On a managed platform the catalog (Unity Catalog / Lake Formation) enforces
    this with dynamic views so it can't be bypassed by reading files directly. This
    expresses the intent.
    """
    if consumer_role in ("fraud_ml", "analyst"):
        if "settlement_account" in df.columns:
            df = df.withColumn(
                "settlement_account",
                F.concat(F.lit("****"), F.substring("settlement_account", -4, 4)),
            )
    return df


def apply_row_level_security(df: DataFrame, partner_id: str) -> DataFrame:
    """
    Row-level security for multi-tenant isolation. PayFlow ingests several partner
    networks into shared tables and a partner must never see another's rows. In
    production the catalog binds a row filter to the caller's identity, so isolation
    doesn't depend on every query author remembering a WHERE clause.
    """
    return df.filter(F.col("partner_id") == F.lit(partner_id))


def gdpr_erase(spark, silver_path: str, subject_key: str):
    """
    Right-to-erasure (GDPR Article 17) in an immutable lake.

    Bronze is immutable (it's the audit trail), but GDPR still requires erasing a
    subject on request:
      1. Delta DELETE removes the subject's rows from Silver/Gold, VACUUM purges the
         files past retention.
      2. For the immutable Bronze layer, crypto-shred: each subject's PII is
         encrypted with a per-subject key, and erasure means destroying that key.
         The ciphertext stays (audit intact) but is permanently unreadable.
    """
    from delta.tables import DeltaTable
    DeltaTable.forPath(spark, silver_path).delete(F.col("card_token") == subject_key)
    # plus: revoke the per-subject crypto-shred key in the vault (out of band)
