"""Validation, dedup and aggregation for EV fleet/charging telematics.

Pure functions over plain dicts so the logic is unit-testable without a
Spark session; the PySpark job in pipeline.py mirrors these rules in
DataFrame expressions.
"""
from __future__ import annotations

from collections import defaultdict
from dataclasses import dataclass

REQUIRED = ("vehicle_id", "event_ts", "event_type")

@dataclass(frozen=True)
class Quarantine:
    record: dict
    reason: str

def validate(rec: dict) -> str | None:
    """Return a quarantine reason, or None if the record is clean."""
    for f in REQUIRED:
        if not rec.get(f):
            return f"missing:{f}"
    soc = rec.get("state_of_charge_pct")
    if soc is not None and not (0 <= soc <= 100):
        return "soc_out_of_range"
    lat, lon = rec.get("lat"), rec.get("lon")
    if lat is not None and not (-90 <= lat <= 90):
        return "lat_out_of_range"
    if lon is not None and not (-180 <= lon <= 180):
        return "lon_out_of_range"
    if rec.get("odometer_km") is not None and rec["odometer_km"] < 0:
        return "negative_odometer"
    return None

def split_valid(records: list[dict]) -> tuple[list[dict], list[Quarantine]]:
    clean, bad = [], []
    for r in records:
        reason = validate(r)
        (bad.append(Quarantine(r, reason)) if reason else clean.append(r))
    return clean, bad

def dedupe(records: list[dict]) -> list[dict]:
    """Idempotent dedup on the natural key; latest ingest wins."""
    by_key: dict[tuple, dict] = {}
    for r in records:
        key = (r["vehicle_id"], r["event_ts"], r["event_type"])
        prev = by_key.get(key)
        if prev is None or r.get("ingest_ts", "") >= prev.get("ingest_ts", ""):
            by_key[key] = r
    return sorted(by_key.values(), key=lambda r: (r["vehicle_id"], r["event_ts"]))

def odometer_regressions(records: list[dict]) -> list[dict]:
    """Flag records where odometer goes backwards for a vehicle (sensor/reset issue)."""
    flagged, last = [], {}
    for r in sorted(records, key=lambda x: (x["vehicle_id"], x["event_ts"])):
        odo = r.get("odometer_km")
        if odo is None:
            continue
        if r["vehicle_id"] in last and odo < last[r["vehicle_id"]]:
            flagged.append(r)
        else:
            last[r["vehicle_id"]] = odo
    return flagged

def daily_fleet_summary(records: list[dict]) -> list[dict]:
    """Gold-layer aggregate: per vehicle per day distance + charging energy."""
    agg: dict[tuple, dict] = defaultdict(lambda: {"events": 0, "charge_kwh": 0.0, "min_odo": None, "max_odo": None})
    for r in records:
        day = str(r["event_ts"])[:10]
        a = agg[(r["vehicle_id"], day)]
        a["events"] += 1
        if r["event_type"] == "charging":
            a["charge_kwh"] += float(r.get("energy_kwh") or 0)
        odo = r.get("odometer_km")
        if odo is not None:
            a["min_odo"] = odo if a["min_odo"] is None else min(a["min_odo"], odo)
            a["max_odo"] = odo if a["max_odo"] is None else max(a["max_odo"], odo)
    out = []
    for (vehicle, day), a in sorted(agg.items()):
        dist = None if a["min_odo"] is None else round(a["max_odo"] - a["min_odo"], 2)
        out.append({"vehicle_id": vehicle, "event_date": day, "events": a["events"],
                    "charge_kwh": round(a["charge_kwh"], 2), "distance_km": dist})
    return out
