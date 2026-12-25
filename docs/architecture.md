# Architecture notes

## Flow

```mermaid
flowchart LR
    A[Vehicle telemetry APIs + battery SOH CSV] --> B[S3 landing]
    B --> C[Bronze: raw, append-only]
    C --> D[Silver: deduped, validated, Iceberg]
    D --> E[Gold: fleet readiness + efficiency aggregates]
    E --> F[Athena / QuickSight dashboards]
    G[Master vehicle data] -. reconciliation .-> D
```

## Decisions

- **Readiness counts deployed vehicles.** `readiness % = (ready +
  deployed) / total * 100`; excluding deployed understates the fleet.
  Six criteria gate "ready": SOC, hub, charging, faults,
  connectivity, timing. Thresholds are fleet configuration.
- **UTC epoch to IST exactly once.** `from_unixtime()` renders in the
  Spark session timezone; chaining `from_utc_timestamp()` on an IST
  session shifts +5:30 twice. Pin session UTC, convert explicitly.
- **Freshness over blind trust.** Vehicle APIs can return months-old
  data; age is flagged and hub staging data is preferred for trip
  timing when telemetry is stale.
- **Reconcile after every join.** Counts checked against the master
  fleet; outer-join NULL timestamps get defaults before the next join
  so vehicles without telemetry do not silently vanish.
- **Partitions year/month/day**, job parameters carry every
  `database.table` reference, one standardised
  `PartitionedGlueTableWriter` write path.

## Scale notes
Partition pruning + predicate pushdown on event date and sort order
`(vehicle_id, event_ts)` within partitions kept runtimes in SLA as
volume grew; Iceberg schema evolution absorbs new telematics fields
as nullable columns without table rewrites.
