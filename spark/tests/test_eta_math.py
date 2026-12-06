from datetime import datetime, timedelta, timezone
import math
import pytest

from spark.eta_math import (
    SpeedLookup,
    compute_eta,
    estimate_carrier_lane_speeds,
    haversine_km,
    is_at_risk,
    parse_utc_timestamp,
)


def test_haversine_alexandria_to_cairo_realistic_distance():
    # Alexandria (31.20, 29.92) -> Cairo (30.04, 31.24) ~ 180.5 km
    dist = haversine_km(31.20, 29.92, 30.04, 31.24)
    assert 175.0 <= dist <= 185.0


def test_haversine_identical_points_returns_zero():
    assert haversine_km(31.20, 29.92, 31.20, 29.92) == 0.0


def test_haversine_antipodal_points_does_not_nan():
    dist = haversine_km(0.0, 0.0, 0.0, 180.0)
    assert not math.isnan(dist)
    assert math.isclose(dist, math.pi * 6371.0, rel_tol=1e-6)


@pytest.mark.parametrize(
    "coords",
    [
        (None, 29.92, 30.04, 31.24),
        (31.20, float("nan"), 30.04, 31.24),
        (31.20, 29.92, float("inf"), 31.24),
    ],
)
def test_haversine_rejects_null_or_non_finite(coords):
    with pytest.raises(ValueError):
        haversine_km(*coords)


def test_parse_utc_timestamp_handles_z_and_naive():
    dt_z = parse_utc_timestamp("2026-12-01T10:30:00Z")
    assert dt_z == datetime(2026, 12, 1, 10, 30, 0, tzinfo=timezone.utc)
    dt_naive = parse_utc_timestamp(datetime(2026, 12, 1, 10, 30, 0))
    assert dt_naive == datetime(2026, 12, 1, 10, 30, 0, tzinfo=timezone.utc)


def test_speed_estimation_3_tier_fallback_and_ignores_invalid_trips():
    trips = [
        {"carrier_id": "C1", "lane": "Alexandria-Cairo", "speed_kmh": 60.0},
        {"carrier_id": "C1", "lane": "Alexandria-Cairo", "speed_kmh": 64.0},
        {"carrier_id": "C1", "lane": "Damietta-Giza", "distance_km": 200.0, "transit_hours": 4.0},
        # Invalid/negative/zero trips must be ignored (never poison averages or divide by zero):
        {"carrier_id": "C1", "lane": "Alexandria-Cairo", "speed_kmh": 0.0},
        {"carrier_id": "C1", "lane": "Alexandria-Cairo", "speed_kmh": -10.0},
        {"carrier_id": "C1", "lane": "Alexandria-Cairo", "distance_km": 100.0, "transit_hours": 0.0},
        {"carrier_id": "C1", "lane": "Alexandria-Cairo", "distance_km": 100.0, "transit_hours": -2.0},
        {"carrier_id": "C4", "lane": "Port Said-Asyut", "speed_kmh": None},
    ]
    lookup = estimate_carrier_lane_speeds(trips, default_speed_kmh=50.0)
    assert isinstance(lookup, SpeedLookup)

    # Tier 1: exact (carrier_id, lane)
    spd1, tier1 = lookup.resolve("C1", "Alexandria-Cairo")
    assert tier1 == "carrier_lane"
    assert spd1 == pytest.approx(62.0)

    # Tier 2: unseen lane for C1 -> falls back to C1 carrier average ((60 + 64 + 50) / 3 = 58.0)
    spd2, tier2 = lookup.resolve("C1", "Port Said-Cairo")
    assert tier2 == "carrier"
    assert spd2 == pytest.approx(58.0)

    # Tier 3: unseen carrier or carrier with only invalid trips -> default 50.0
    spd3, tier3 = lookup.resolve("C4", "Port Said-Asyut")
    assert tier3 == "default"
    assert spd3 == 50.0


def test_speed_estimation_rejects_non_positive_default():
    with pytest.raises(ValueError):
        estimate_carrier_lane_speeds([], default_speed_kmh=0.0)


def test_compute_eta_and_at_risk_before_promised_date():
    ref_time = "2026-12-01T10:00:00Z"
    # Alexandria -> Cairo (~180.5 km) at 45 km/h => ~4.01 hours => ~14:01Z
    eta = compute_eta(ref_time, 31.20, 29.92, 30.04, 31.24, avg_speed_kmh=45.0)
    assert eta is not None
    assert eta > parse_utc_timestamp(ref_time) + timedelta(hours=3.9)
    assert eta < parse_utc_timestamp(ref_time) + timedelta(hours=4.2)

    # Promised at 13:00Z (not yet passed at ref_time 10:00Z), but ETA ~14:01Z > promised
    assert is_at_risk(eta, "2026-12-01T13:00:00Z", status="picked_up") is True
    # Promised at 16:00Z -> on schedule
    assert is_at_risk(eta, "2026-12-01T16:00:00Z", status="picked_up") is False
    # Exact boundary equality ETA == promised_date -> NOT at risk
    assert is_at_risk(eta, eta, status="out_for_delivery") is False
    # Already delivered -> NEVER flagged at risk even if ETA > promised
    assert is_at_risk(eta, "2026-12-01T13:00:00Z", status="delivered") is False


@pytest.mark.parametrize(
    "args",
    [
        (None, 31.20, 29.92, 30.04, 31.24, 50.0),
        ("2026-12-01T10:00:00Z", None, 29.92, 30.04, 31.24, 50.0),
        ("2026-12-01T10:00:00Z", 31.20, 29.92, 30.04, 31.24, 0.0),
        ("2026-12-01T10:00:00Z", 31.20, 29.92, 30.04, 31.24, -20.0),
        ("2026-12-01T10:00:00Z", 31.20, 29.92, 30.04, 31.24, None),
    ],
)
def test_compute_eta_returns_none_on_invalid_inputs(args):
    assert compute_eta(*args) is None


def test_is_at_risk_returns_false_when_eta_or_promised_missing():
    assert is_at_risk(None, "2026-12-01T13:00:00Z", status="at_port") is False
    assert is_at_risk("2026-12-01T14:00:00Z", None, status="at_port") is False


@pytest.mark.parametrize(
    "coords",
    [
        (90.1, 0.0, 0.0, 0.0),
        (-90.1, 0.0, 0.0, 0.0),
        (0.0, 180.1, 0.0, 0.0),
        (0.0, -180.1, 0.0, 0.0),
    ],
)
def test_haversine_rejects_out_of_range_coordinates(coords):
    with pytest.raises(ValueError):
        haversine_km(*coords)


def test_haversine_accepts_geographic_boundaries():
    assert haversine_km(90.0, -180.0, -90.0, 180.0) > 20000.0


def test_speed_estimation_rejects_negative_direct_speed_even_with_distance_and_hours():
    trips = [
        {"carrier_id": "C1", "lane": "Alexandria-Cairo", "speed_kmh": 60.0},
        {
            "carrier_id": "C1",
            "lane": "Alexandria-Cairo",
            "speed_kmh": -15.0,
            "distance_km": 200.0,
            "transit_hours": 2.0,
        },
    ]
    lookup = estimate_carrier_lane_speeds(trips)
    spd, tier = lookup.resolve("C1", "Alexandria-Cairo")
    assert tier == "carrier_lane"
    assert spd == pytest.approx(60.0)


def test_compute_eta_returns_none_on_timedelta_overflow():
    assert compute_eta("2026-12-01T10:00:00Z", 31.20, 29.92, 30.04, 31.24, avg_speed_kmh=1e-9) is None


def test_is_at_risk_returns_false_on_malformed_timestamp():
    assert is_at_risk("not-a-date", "2026-12-01T13:00:00Z", status="picked_up") is False
    assert is_at_risk("2026-12-01T14:00:00Z", "bad-date", status="picked_up") is False
