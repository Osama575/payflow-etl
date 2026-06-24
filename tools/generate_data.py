"""
Synthetic data generator.

In production the data comes from Kafka/CDC/API/S3 (see bronze.py). This fakes the
same shapes as flat files in data/landing/ so the pipeline runs on one machine with
nothing external, seeded with the problems it's built to handle:

  duplicate transaction_ids   -> the dedup MERGE
  malformed rows              -> the quarantine gate
  pan + cvv                   -> PCI minimisation
  power-law merchant skew     -> the skew handling
  late events                 -> the watermark
  a good and a bad FX batch   -> the FX incident + semantic gate

Totals stay stable because everything that affects them (amounts, currencies,
merchants, which rows are dup/bad, event times) uses one RNG seeded at 42. Cosmetic
fields (names, accounts, PANs) use Faker when present and a stdlib fallback
otherwise, and never touch that RNG, so Faker on/off doesn't move the numbers.

  python tools/generate_data.py   (pip install faker first if you want nicer names)
"""

import csv
import json
import os
import random
import uuid
from datetime import datetime, timedelta, timezone

# Drives the totals. Keep every total-affecting draw on this instance.
rng = random.Random(42)

# Faker for cosmetic fields only, with a stdlib fallback so this runs anywhere.
try:
    from faker import Faker
    Faker.seed(42)
    fake = Faker("en_GB")
    _HAS_FAKER = True
except ImportError:
    fake = None
    _HAS_FAKER = False

# Cosmetic-only RNG (pan, cvv, fallback names). Separate from rng so cosmetics can
# change without shifting the totals.
cosmetic = random.Random(7)

ROOT = os.path.join(os.path.dirname(__file__), "..", "data")
LANDING = os.path.join(ROOT, "landing")
N_TXNS = 5000
DUP_RATE = 0.02
BAD_RATE = 0.01
LATE_RATE = 0.01

CURRENCIES = ["GBP", "USD", "EUR", "NGN"]

# 20 merchants, first three are the mega-merchants that take most of the volume.
# That's the power law that creates skew on merchant_id.
MERCHANTS = [f"MER{1000 + i}" for i in range(20)]
MEGA = MERCHANTS[:3]


def _weighted_merchant():
    # ~70% of txns go to the 3 mega merchants. Uses rng because merchant choice
    # affects the per-merchant totals.
    if rng.random() < 0.70:
        return rng.choice(MEGA)
    return rng.choice(MERCHANTS[3:])


def write_merchants(path):
    # Cosmetic + Faker only. Never touches rng.
    cats = ["grocery", "travel", "electronics", "fuel", "hospitality"]
    with open(path, "w", newline="") as f:
        w = csv.writer(f)
        w.writerow(["merchant_id", "merchant_name", "merchant_category", "settlement_account"])
        for m in MERCHANTS:
            name = fake.company() if _HAS_FAKER else f"Merchant {m[-2:]}"
            account = fake.iban() if _HAS_FAKER else \
                f"GB{cosmetic.randint(10, 99)}PAYF{cosmetic.randint(10**7, 10**8 - 1)}"
            w.writerow([m, name, cosmetic.choice(cats), account])


def _one_txn(base_time):
    # Total-affecting fields use rng; cosmetic fields (pan, cvv) don't.
    cur = rng.choice(CURRENCIES)
    pan = (fake.credit_card_number() if _HAS_FAKER
           else "".join(str(cosmetic.randint(0, 9)) for _ in range(16)))
    return {
        "transaction_id": str(uuid.uuid4()),
        "merchant_id": _weighted_merchant(),
        "partner_id": cosmetic.choice(["PARTNER_A", "PARTNER_B"]),  # for RLS
        "amount": round(rng.uniform(1.0, 500.0), 2),
        "currency": cur,
        "pan": pan,                                                 # tokenised at ingest
        "cvv": str(cosmetic.randint(100, 999)),                     # dropped at ingest
        "event_time": base_time.isoformat(),
    }


def write_transactions(path):
    # Base events on yesterday so they're always in the past when validated. A
    # hardcoded future date would trip the future-timestamp guard, which we only
    # want for the deliberately-bad rows below.
    start = (datetime.now(timezone.utc) - timedelta(days=1)).replace(
        hour=0, minute=0, second=0, microsecond=0
    )

    rows = []
    for _ in range(N_TXNS):
        t = start + timedelta(seconds=rng.randint(0, 86_399))
        rows.append(_one_txn(t))

    # duplicates: same transaction_id reappears
    for r in rng.sample(rows, int(N_TXNS * DUP_RATE)):
        rows.append(dict(r))

    # malformed rows for the quarantine path
    for _ in range(int(N_TXNS * BAD_RATE)):
        bad = _one_txn(start)
        kind = rng.choice(["null_merchant", "neg_amount", "future_time"])
        if kind == "null_merchant":
            bad["merchant_id"] = None
        elif kind == "neg_amount":
            bad["amount"] = -abs(bad["amount"])
        else:
            bad["event_time"] = (start + timedelta(days=3650)).isoformat()
        rows.append(bad)

    # flag some as late-arriving (illustrative, for the watermark path)
    for r in rng.sample(rows, int(len(rows) * LATE_RATE)):
        r["_note"] = "late_arrival"

    rng.shuffle(rows)
    with open(path, "w") as f:
        for r in rows:
            f.write(json.dumps(r) + "\n")
    return len(rows)


def write_fx(path, bad=False):
    # GBP is base = 1.0. Rates are "1 unit of currency = X GBP".
    good = {"USD/GBP": 0.79, "EUR/GBP": 0.85, "NGN/GBP": 0.00049, "GBP/GBP": 1.0}
    if bad:
        # the incident: a provider outage returns stale near-zero rates. Valid
        # shape, wrong value.
        good = {k: 0.00001 for k in good}
        good["GBP/GBP"] = 1.0
    now = datetime.now(timezone.utc).isoformat()
    with open(path, "w") as f:
        for pair, rate in good.items():
            f.write(json.dumps({"pair": pair, "rate": rate, "as_of": now}) + "\n")


def main():
    os.makedirs(os.path.join(LANDING, "transactions"), exist_ok=True)
    os.makedirs(os.path.join(LANDING, "fx"), exist_ok=True)
    os.makedirs(os.path.join(LANDING, "merchants"), exist_ok=True)

    write_merchants(os.path.join(LANDING, "merchants", "merchants.csv"))
    n = write_transactions(os.path.join(LANDING, "transactions", "transactions.json"))
    write_fx(os.path.join(LANDING, "fx", "fx_rates_good.json"), bad=False)
    write_fx(os.path.join(LANDING, "fx", "fx_rates_bad.json"), bad=True)
    write_fx(os.path.join(LANDING, "fx", "fx_rates_previous.json"), bad=False)

    print(f"generated {n} transaction rows (incl. duplicates + bad rows)")
    print(f"faker: {'on' if _HAS_FAKER else 'off (stdlib fallback)'}")
    print(f"20 merchants ({len(MEGA)} mega-merchants for skew)")
    print("FX: good batch, bad batch (incident), previous baseline")
    print(f"landing dir: {os.path.abspath(LANDING)}")


if __name__ == "__main__":
    main()
