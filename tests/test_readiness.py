from datetime import UTC

import pytest

from ev_telematics.readiness import (
    ReadinessConfig,
    epoch_utc_to_ist,
    evaluate_readiness,
    fill_null_timestamps,
    freshness_flag,
    guard_double_shift,
    partition_keys,
    readiness_pct,
    reconcile_counts,
)


def test_readiness_counts_deployed_as_available():
    # 40 ready + 20 deployed of 67 master fleet
    assert readiness_pct(40, 20, 67) == 89.55
    assert readiness_pct(0, 0, 0) == 0.0


def test_epoch_utc_to_ist_single_shift():
    # 2026-12-01T00:00:00Z == 05:30 IST same day
    dt = epoch_utc_to_ist(1796083200)
    assert (dt.hour, dt.minute) == (5, 30)
    assert dt.utcoffset().total_seconds() == 5.5 * 3600
    assert dt.astimezone(UTC).hour == 0


def test_double_shift_guard():
    guard_double_shift("UTC")
    with pytest.raises(ValueError):
        guard_double_shift("Asia/Kolkata")


def test_six_criteria_all_must_pass():
    v = {"vehicle_id": "V1", "state_of_charge_pct": 92, "at_hub": True,
         "charging_status": "charged", "active_faults": [], "connected": True}
    assert evaluate_readiness(v)["ready"] is True
    low = {**v, "state_of_charge_pct": 40}
    out = evaluate_readiness(low)
    assert out["ready"] is False and out["checks"]["soc"] is False
    # threshold is configurable, not hard-coded fact
    assert evaluate_readiness(low, ReadinessConfig(min_soc_pct=30))["ready"] is True


def test_freshness_flags_stale_api_data():
    now = 1796083200
    assert freshness_flag(now - 3600, now)["is_stale"] is False
    stale = freshness_flag(now - 90 * 86400, now)  # months-old API data
    assert stale["is_stale"] is True
    assert stale["prefer_hub_staging_for_trip_timing"] is True


def test_reconciliation_vs_master_fleet():
    master = {f"V{i}" for i in range(67)}
    stage = master - {"V3", "V9"} | {"VX"}
    out = reconcile_counts(master, stage)
    assert out["ok"] is False
    assert out["missing"] == ["V3", "V9"] and out["unexpected"] == ["VX"]
    assert reconcile_counts(master, master)["ok"] is True


def test_null_timestamps_filled_before_next_join():
    recs = [{"vehicle_id": "V1", "event_ts": None},
            {"vehicle_id": "V2", "event_ts": "2026-12-01T05:30:00+05:30"}]
    out = fill_null_timestamps(recs, "2026-12-01T00:00:00+05:30")
    assert out[0]["timestamp_was_null"] is True and out[0]["event_ts"]
    assert out[1]["timestamp_was_null"] is False


def test_partition_keys_year_month_day():
    assert partition_keys(epoch_utc_to_ist(1796083200)) == {"year": 2026, "month": 12, "day": 1}
