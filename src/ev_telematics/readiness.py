"""Fleet readiness, timezone and reconciliation rules.

Business rules from production (clean-room reference):
- readiness % = (ready + deployed) / total * 100. Deployed vehicles are
  operationally available; excluding them understates readiness.
- Six readiness criteria: SOC, hub location, charging status, fault
  conditions, connectivity, timing. Thresholds/cutoffs are fleet-specific
  and were NOT published, so they are explicit configuration here with
  clearly-labelled illustrative defaults — never hard-code a guess as fact.
- Source timestamps are Unix epoch UTC; convert to IST (Asia/Kolkata)
  before any calculation, guarding against the double-shift trap:
  from_unixtime() renders in the Spark session timezone, so chaining
  from_utc_timestamp() on an IST session shifts twice.
- Freshness: vehicle APIs can return months-old data; flag age and prefer
  hub staging data for trip timing.
- Reconciliation: vehicle count is checked against the master fleet after
  every join; outer-join NULL timestamps get defaults before the next join.
"""
from __future__ import annotations

from dataclasses import dataclass
from datetime import UTC, datetime, timedelta, timezone

IST = timezone(timedelta(hours=5, minutes=30), name="IST")


@dataclass(frozen=True)
class ReadinessConfig:
    """Configurable defaults — illustrative, tune per fleet."""

    min_soc_pct: float = 80.0  # configurable default, not a published threshold
    max_data_age_hours: float = 24.0  # configurable freshness window
    readiness_window_hours: float = 24.0


def epoch_utc_to_ist(epoch_seconds: float) -> datetime:
    """Unix epoch (UTC) -> aware IST datetime. Single conversion, no double shift."""
    return datetime.fromtimestamp(epoch_seconds, tz=UTC).astimezone(IST)


def guard_double_shift(session_tz: str) -> None:
    """Raise if the Spark session tz would double-shift epoch conversion.

    In PySpark: F.from_unixtime(ts) renders in spark.sql.session.timeZone.
    If that is already Asia/Kolkata, do NOT also apply from_utc_timestamp.
    Pin the session to UTC and convert once, explicitly.
    """
    if session_tz.strip().lower() in {"asia/kolkata", "ist", "utc+05:30"}:
        raise ValueError(
            "Session timezone is already IST: from_unixtime() + "
            "from_utc_timestamp() would shift +5:30 twice. Pin session to UTC."
        )


def readiness_pct(ready: int, deployed: int, total: int) -> float:
    if total <= 0:
        return 0.0
    return round((ready + deployed) / total * 100, 2)


def evaluate_readiness(vehicle: dict, cfg: ReadinessConfig = ReadinessConfig()) -> dict:
    """Six-criteria check; returns per-criterion pass/fail + overall ready."""
    checks = {
        "soc": (vehicle.get("state_of_charge_pct") or 0) >= cfg.min_soc_pct,
        "hub": bool(vehicle.get("at_hub")),
        "charging": vehicle.get("charging_status") in {"charged", "charging_complete", "idle_plugged"},
        "faults": not vehicle.get("active_faults"),
        "connectivity": bool(vehicle.get("connected")),
        "timing": bool(vehicle.get("within_readiness_window", True)),
    }
    return {"vehicle_id": vehicle.get("vehicle_id"), "checks": checks,
            "ready": all(checks.values())}


def freshness_flag(event_epoch: float, now_epoch: float,
                   cfg: ReadinessConfig = ReadinessConfig()) -> dict:
    age_h = (now_epoch - event_epoch) / 3600
    return {"age_hours": round(age_h, 2), "is_stale": age_h > cfg.max_data_age_hours,
            "prefer_hub_staging_for_trip_timing": age_h > cfg.max_data_age_hours}


def reconcile_counts(master_ids: set, stage_ids: set) -> dict:
    """Vehicle-count reconciliation vs master fleet after each join."""
    return {"master_count": len(master_ids), "stage_count": len(stage_ids),
            "missing": sorted(master_ids - stage_ids),
            "unexpected": sorted(stage_ids - master_ids),
            "ok": master_ids == stage_ids}


def fill_null_timestamps(records: list[dict], default_ts: str) -> list[dict]:
    """Outer joins leave NULL timestamps for vehicles without telemetry;
    assign defaults so later timestamp joins don't silently drop them."""
    return [{**r, "event_ts": r.get("event_ts") or default_ts,
             "timestamp_was_null": r.get("event_ts") is None} for r in records]


def partition_keys(ts_ist: datetime) -> dict:
    """year/month/day partition layout used across layers."""
    return {"year": ts_ist.year, "month": ts_ist.month, "day": ts_ist.day}
