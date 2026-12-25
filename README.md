# EV Telematics Platform

A reference implementation of the patterns behind a production engagement I led at AWS: **6 PySpark pipelines ingesting fleet and charging telematics from S3 into Apache Iceberg**, delivered on date and closing at 10/10 CSAT.

> This is clean-room reference code written for portfolio purposes — no client code, data, or identifiers. The architecture, partitioning, and quality patterns are the ones that mattered in production.

## Architecture

```
S3 landing (JSON/Parquet, per-vehicle events)
   │
   ▼  Bronze  — raw, append-only, schema-on-read, ingest_date partition
   ▼  Silver  — deduped, validated, typed; Iceberg, partitioned by event_date + region
   ▼  Gold    — fleet/charging aggregates for BI (Redshift / Athena / QuickSight)
```

Design choices that kept runtimes within SLA as volumes scaled:

- **Partition pruning + predicate pushdown** — every query filters on `event_date`; Iceberg partition specs hide that from consumers.
- **Sort order within partitions** (`vehicle_id`, `event_ts`) so per-vehicle lookups skip most files.
- **Schema evolution** — new telematics fields land as nullable columns; no table rewrites.
- **Late-arriving data** — MERGE-based upserts keyed on `(vehicle_id, event_ts, event_type)`, idempotent re-runs.
- **Compaction + snapshot expiry** as scheduled maintenance, not an afterthought.
- **Data quality gates** between layers: null/range checks on SOC, odometer monotonicity, GPS bounds — bad records quarantined, never silently dropped.

## What's in here

| Path | What |
|---|---|
| `src/ev_telematics/transforms.py` | Pure-Python validation/dedup/aggregation logic (unit-testable without Spark) |
| `src/ev_telematics/pipeline.py` | PySpark + Iceberg job skeleton: bronze → silver MERGE → gold |
| `tests/` | pytest suite for the transform logic |
| `.github/workflows/ci.yml` | CI: lint + tests on every push |

## Stack

Python · PySpark · Apache Iceberg · AWS Glue · S3 · Athena/Redshift · pytest · GitHub Actions

## Running tests

```bash
pip install -e . && pytest -q
```

## Fleet readiness (business rules)

```
readiness % = (ready + deployed) / total * 100
```

Deployed vehicles are operationally available — excluding them understates
readiness. A vehicle is *ready* only when all six criteria pass: **SOC,
hub location, charging status, fault conditions, connectivity, timing**
(24-hour readiness windows). Thresholds/cutoffs are fleet-specific
configuration (`ReadinessConfig`), with illustrative defaults in code —
they were never published, so nothing here presents a guess as fact.

Hard-won production lessons encoded in `src/ev_telematics/readiness.py`:

- **UTC epoch → IST, once.** Source timestamps are Unix epoch UTC.
  `from_unixtime()` renders in the Spark session timezone, so chaining
  `from_utc_timestamp()` on an IST session shifts +5:30 twice. Pin the
  session to UTC, convert explicitly, guard in code.
- **Freshness flags.** Vehicle APIs can return months-old data. Every
  record carries an age; stale records are flagged and hub staging data
  is preferred for trip timing.
- **Count reconciliation.** Vehicle count is checked against the master
  fleet after every join; missing/unexpected IDs are reported, not
  silently lost.
- **NULL timestamps from outer joins** (vehicles without telemetry) get
  defaults before the next join, or they fail timestamp joins and vanish.
- **Partitions:** `year/month/day` across layers; job parameters carry
  every `database.table` reference — no hard-coded names.
- **Writes** go through a `PartitionedGlueTableWriter` pattern: one
  standardised partitioned-write path (see `pipeline.py`).
- **Dashboards (QuickSight):** readiness rate + redeployment time
  calculated fields, efficiency categories by fleet type (Bus 9m,
  Bus 12m, Car) and ambient temperature — thresholds configurable.

Six core sources feed the platform: fleet readiness (primary),
consolidated master vehicle data (reference), efficiency, utilization,
vehicle health/consumption, battery usage (incl. SOH CSVs).

## Docs and examples

- [`docs/architecture.md`](docs/architecture.md) — flow diagram and decision notes
- [`examples/readiness_demo.py`](examples/readiness_demo.py) — runnable readiness demo
  on synthetic sample data: `PYTHONPATH=src python examples/readiness_demo.py`
