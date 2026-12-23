from ev_telematics.transforms import (
    daily_fleet_summary,
    dedupe,
    odometer_regressions,
    split_valid,
)

BASE = {"vehicle_id": "V1", "event_ts": "2026-12-01T08:00:00", "event_type": "trip",
        "state_of_charge_pct": 72, "odometer_km": 12000.0, "ingest_ts": "2026-12-01T09:00:00"}

def test_valid_record_passes():
    clean, bad = split_valid([BASE]); assert clean and not bad

def test_soc_out_of_range_quarantined():
    clean, bad = split_valid([{**BASE, "state_of_charge_pct": 140}])
    assert not clean and bad[0].reason == "soc_out_of_range"

def test_missing_key_quarantined():
    _, bad = split_valid([{**BASE, "vehicle_id": None}]); assert bad[0].reason == "missing:vehicle_id"

def test_dedupe_latest_ingest_wins():
    newer = {**BASE, "state_of_charge_pct": 70, "ingest_ts": "2026-12-01T10:00:00"}
    out = dedupe([BASE, newer]); assert len(out) == 1 and out[0]["state_of_charge_pct"] == 70

def test_odometer_regression_flagged():
    later = {**BASE, "event_ts": "2026-12-01T12:00:00", "odometer_km": 11900.0}
    assert odometer_regressions([BASE, later]) == [later]

def test_daily_summary_distance_and_charge():
    recs = [BASE,
            {**BASE, "event_ts": "2026-12-01T18:00:00", "odometer_km": 12085.5},
            {**BASE, "event_ts": "2026-12-01T19:00:00", "event_type": "charging", "energy_kwh": 31.25, "odometer_km": 12085.5}]
    [row] = daily_fleet_summary(recs)
    assert row["distance_km"] == 85.5 and row["charge_kwh"] == 31.25 and row["events"] == 3
