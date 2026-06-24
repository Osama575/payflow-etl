# PayFlow

A runnable, tested Spark + Delta Lake ETL pipeline for payment transactions. It
ingests raw payments, validates and deduplicates them, normalises everything to
GBP, and produces two outputs: a daily settlement report for finance and
near-real-time fraud features for the ML team.

It also ships with a synthetic data generator and a local demo that walks through a
real failure mode end to end: an FX rate provider returns stale near-zero rates
that look valid but silently understate settlement by about 61%, the pipeline
catches it with a semantic check, and recovers the correct numbers with Delta time
travel.

Everything here runs on one machine. No cluster, no cloud account.

## Architecture

```mermaid
flowchart LR
    subgraph SRC[Sources]
        K[Kafka CDC<br/>transactions]
        FX[FX rates API]
        MER[Merchant CSV]
    end

    subgraph BRONZE[Bronze - raw, immutable]
        B[Landing zone<br/>PCI tokenise at the edge]
    end

    subgraph SILVER[Silver - validated]
        Q{Quality gates<br/>structural + semantic}
        D[Dedup MERGE<br/>on transaction_id]
        E[Enrich<br/>FX to GBP + merchant]
    end

    subgraph GOLD[Gold - consumer outputs]
        G1[Settlement report<br/>BATCH - finance]
        G2[Fraud features<br/>STREAM - ML]
    end

    QR[(Quarantine<br/>+ alert)]

    K --> B
    FX --> B
    MER --> B
    B --> Q
    Q -->|bad rows| QR
    Q -->|clean| D
    D --> E
    E --> G1
    E --> G2
```

Two ideas drive the design:

1. **Quality means structural and semantic.** Checking that a value is well-formed
   is not the same as checking that it is correct. The FX incident is the whole
   point: a near-zero exchange rate is a valid double and economically nonsense at
   the same time.
2. **Two consumers, two SLAs, two code paths.** Finance needs settlement to be
   correct and can wait (batch). Fraud needs signal in minutes and can tolerate a
   slightly stale or dropped event (stream). Same Silver source, different
   guarantees. That is why this is a hybrid pipeline rather than pure streaming.

## The FX incident, in three acts

The demo (`scripts/demo.py`) runs the real pipeline and prints three stages:

| Act | What happens | Settlement |
| --- | --- | --- |
| 1. Healthy | Good FX rates, normal run | GBP 817,666.32 |
| 2. Incident | Provider outage returns stale near-zero rates. Structurally valid, so they pass every check and corrupt the total | GBP 316,414.73 (about 61% low) |
| 3. Detect + recover | The semantic gate rejects the 3 bad rates; Delta time travel restores the healthy figure exactly | GBP 817,666.32 |

The fix is a sanity bound in [src/payflow/quality.py](src/payflow/quality.py): reject
any FX rate that moves more than 10% from the last known-good rate for that pair. A
move that large in an hour is a data fault, not a market move.

## Quickstart

Prerequisites: a JDK (Temurin 17 works), and on Windows the Hadoop helpers
`winutils.exe` + `hadoop.dll` in `C:\hadoop\bin`. The scripts under `scripts/` set
up the rest of the environment for you (they also re-run under the project's
Python 3.11 venv when it is present).

```
python scripts/gen.py       # generate the synthetic landing data (run it the day you demo)
python scripts/demo.py      # run the pipeline and the FX incident
python scripts/inspect_stages.py  # print every stage's output, formatted
python scripts/export.py    # run the pipeline and write CSV exports to data/exports/
python scripts/test.py      # run the test suite (extra args pass through to pytest)
```

Running it by hand instead of the scripts:

```
pip install -r requirements.txt
python tools/generate_data.py
set JAVA_HOME=C:\Path\To\jdk-17   &  set HADOOP_HOME=C:\hadoop
set PYTHONPATH=src
python -m payflow.local_run
pytest
```

## What you get out of it

`scripts/export.py` writes openable CSVs, grouped by act, under `data/exports/`:

```
data/exports/
  summary.csv                              the three totals side by side
  act1_healthy/settlement_healthy.csv      GBP 817,666.32
  act2_incident/settlement_corrupted.csv   GBP 316,414.73
  act3_detect_recover/
    fx_rates_evaluated.csv                 the gate's verdict per rate (3 rejected)
    settlement_recovered.csv               GBP 817,666.32, restored
  supporting/
    silver_transactions.csv                5000 deduplicated rows
    quarantined_transactions.csv           the 50 bad rows and why
```

Open `act1_healthy` and `act2_incident` side by side: same merchants, but the GBP
column collapses for everything that needed an FX conversion.

## Project layout

```
src/payflow/
  spark_session.py    production SparkSession builder (Delta, AQE, broadcast)
  bronze.py           raw ingestion, one strategy per source (CDC, batch)
  quality.py          the gates: structural validation + the FX semantic check
  silver.py           dedup MERGE, schema policy, watermark, FX/merchant enrich
  gold.py             settlement (batch) and fraud features (stream)
  security.py         PCI tokenisation, masking, row-level security, GDPR erase
  local_run.py        the local end-to-end demo

tools/
  generate_data.py    synthetic landing data (deterministic totals, seed 42)
  inspect_lake.py     formatted view of every stage
  export_acts.py      act-by-act CSV export

scripts/              one-command Python wrappers (gen, demo, inspect_stages,
                      export, test) that set up the environment
tests/                pytest suite (structural split, FX gate, MERGE idempotency,
                      GBP enrichment, schema-contract violation)
configs/pipeline.yaml externalised paths, thresholds, SLAs
```

## How each piece works

- **bronze.py** keeps the raw data exactly as received so it can serve as the audit
  trail and replay source. Each source uses an ingestion strategy that fits how it
  changes: transactions over Debezium CDC on Kafka, FX and merchants as batch.
- **quality.py** splits every input into clean and quarantined. Bad rows are kept
  and alerted on, never silently dropped, and a few bad records never fail the job.
- **silver.py** is where the hard problems live. Duplicates from at-least-once
  delivery are collapsed by a Delta MERGE on `transaction_id`, which is idempotent
  so replays cannot double-count money. A 2-hour watermark handles late events.
  Schema changes are policy: additive columns flow through, breaking changes raise
  and alert. Enrichment broadcasts the small merchant table to avoid shuffling the
  large transaction side.
- **gold.py** is the SLA split made literal: a batch settlement table and a
  streaming fraud-features table off the same Silver source.
- **security.py** minimises PCI scope at the edge by dropping CVV and tokenising the
  PAN, so the lake holds tokens rather than card numbers. It also covers column
  masking, row-level multi-tenant isolation, and GDPR erasure (delete for Silver
  and Gold, crypto-shredding for the immutable Bronze layer).

## Notes on the environment

- Pinned to **Spark 4.0.0 / delta-spark 4.0.0**. Spark needs a JVM, and on Windows
  it needs Hadoop's `winutils.exe` and `hadoop.dll`.
- The Delta tables under `data/lake/` are folders of binary Parquet plus a readable
  `_delta_log/` JSON commit log. Use `scripts/inspect_stages.py` or
  `scripts/export.py` to read the data;
  a text editor cannot open Parquet.
- Settlement totals are deterministic (seed 42), but the generator dates events to
  "yesterday", so regenerate the data on the day you run the demo.
- The wrapper scripts run under a local Python with the JDK and Hadoop helpers set.
  On Windows, the Spark Python worker is happiest on Python 3.11; the file-based
  demo runs entirely on the JVM and is not affected.
