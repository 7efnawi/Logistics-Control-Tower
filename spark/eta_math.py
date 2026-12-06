"""Pure ETA math, Haversine distance, and 3-tier carrier-lane speed estimation."""
from __future__ import annotations

import math
from collections import defaultdict
from collections.abc import Iterable, Mapping
from dataclasses import dataclass
from datetime import datetime, timedelta, timezone
from typing import Any

from spark.batch_config import DEFAULT_SPEED_KMH, EARTH_RADIUS_KM


def _validate_coord(value: float | None, name: str, min_val: float, max_val: float) -> float:
    if value is None or isinstance(value, bool):
        raise ValueError(f"Coordinate '{name}' cannot be null.")
    num = float(value)
    if not math.isfinite(num):
        raise ValueError(f"Coordinate '{name}' must be finite, got {value!r}.")
    if num < min_val or num > max_val:
        raise ValueError(f"Coordinate '{name}' must be in [{min_val}, {max_val}], got {num}.")
    return num


def haversine_km(lat1: float, lon1: float, lat2: float, lon2: float) -> float:
    """Compute great-circle distance in kilometers with floating-point clamping."""
    phi1 = math.radians(_validate_coord(lat1, "lat1", -90.0, 90.0))
    lam1 = math.radians(_validate_coord(lon1, "lon1", -180.0, 180.0))
    phi2 = math.radians(_validate_coord(lat2, "lat2", -90.0, 90.0))
    lam2 = math.radians(_validate_coord(lon2, "lon2", -180.0, 180.0))

    dphi = phi2 - phi1
    dlam = lam2 - lam1

    a = math.sin(dphi / 2.0) ** 2 + math.cos(phi1) * math.cos(phi2) * math.sin(dlam / 2.0) ** 2
    a = min(1.0, max(0.0, a))
    return 2.0 * EARTH_RADIUS_KM * math.asin(math.sqrt(a))


def parse_utc_timestamp(value: str | datetime) -> datetime:
    """Parse an ISO-8601 string or datetime into a timezone-aware UTC datetime."""
    if isinstance(value, datetime):
        if value.tzinfo is None:
            return value.replace(tzinfo=timezone.utc)
        return value.astimezone(timezone.utc)
    if isinstance(value, str):
        normalized = value.strip()
        if normalized.endswith("Z"):
            normalized = normalized[:-1] + "+00:00"
        dt = datetime.fromisoformat(normalized)
        if dt.tzinfo is None:
            return dt.replace(tzinfo=timezone.utc)
        return dt.astimezone(timezone.utc)
    raise TypeError(f"Expected str or datetime, got {type(value).__name__}.")


def _positive_finite(value: Any) -> float | None:
    if value is None or isinstance(value, bool):
        return None
    try:
        num = float(value)
    except (TypeError, ValueError):
        return None
    if not math.isfinite(num) or num <= 0.0:
        return None
    return num


@dataclass(frozen=True)
class SpeedLookup:
    """3-tier speed lookup: (carrier_id, lane) -> carrier_id -> default_speed_kmh."""

    carrier_lane_speeds: dict[tuple[str, str], float]
    carrier_speeds: dict[str, float]
    default_speed_kmh: float = DEFAULT_SPEED_KMH

    def resolve(self, carrier_id: str | None, lane: str | None) -> tuple[float, str]:
        """Return (avg_speed_kmh, tier_name) without ever returning <= 0."""
        if carrier_id and lane:
            lane_speed = self.carrier_lane_speeds.get((carrier_id, lane))
            if lane_speed is not None and lane_speed > 0.0:
                return lane_speed, "carrier_lane"
        if carrier_id:
            carrier_speed = self.carrier_speeds.get(carrier_id)
            if carrier_speed is not None and carrier_speed > 0.0:
                return carrier_speed, "carrier"
        return self.default_speed_kmh, "default"


def _extract_trip_speed(trip: Mapping[str, Any]) -> float | None:
    if trip.get("speed_kmh") is not None:
        return _positive_finite(trip.get("speed_kmh"))
    distance = _positive_finite(trip.get("distance_km"))
    transit_hours = _positive_finite(trip.get("transit_hours"))
    if distance is not None and transit_hours is not None:
        return distance / transit_hours
    return None


def estimate_carrier_lane_speeds(
    completed_trips: Iterable[Mapping[str, Any]],
    default_speed_kmh: float = DEFAULT_SPEED_KMH,
) -> SpeedLookup:
    """Estimate mean moving speeds per (carrier_id, lane) and per carrier_id."""
    valid_default = _positive_finite(default_speed_kmh)
    if valid_default is None:
        raise ValueError(f"default_speed_kmh must be positive and finite, got {default_speed_kmh!r}.")

    by_lane: dict[tuple[str, str], list[float]] = defaultdict(list)
    by_carrier: dict[str, list[float]] = defaultdict(list)

    for trip in completed_trips:
        carrier_id = trip.get("carrier_id")
        if not carrier_id or not isinstance(carrier_id, str):
            continue
        speed = _extract_trip_speed(trip)
        if speed is None:
            continue
        by_carrier[carrier_id].append(speed)
        lane = trip.get("lane")
        if lane and isinstance(lane, str):
            by_lane[(carrier_id, lane)].append(speed)

    carrier_lane_speeds = {key: sum(vals) / len(vals) for key, vals in by_lane.items()}
    carrier_speeds = {key: sum(vals) / len(vals) for key, vals in by_carrier.items()}
    return SpeedLookup(
        carrier_lane_speeds=carrier_lane_speeds,
        carrier_speeds=carrier_speeds,
        default_speed_kmh=valid_default,
    )


def compute_eta(
    ref_time: str | datetime | None,
    current_lat: float | None,
    current_lon: float | None,
    dest_lat: float | None,
    dest_lon: float | None,
    avg_speed_kmh: float | None,
) -> datetime | None:
    """Compute UTC ETA = ref_time + remaining_distance / avg_speed_kmh, or None if invalid."""
    if ref_time is None:
        return None
    valid_speed = _positive_finite(avg_speed_kmh)
    if valid_speed is None:
        return None
    try:
        remaining_km = haversine_km(current_lat, current_lon, dest_lat, dest_lon)  # type: ignore[arg-type]
        base_dt = parse_utc_timestamp(ref_time)
        return base_dt + timedelta(hours=remaining_km / valid_speed)
    except (TypeError, ValueError, OverflowError):
        return None


def is_at_risk(
    eta: str | datetime | None,
    promised_date: str | datetime | None,
    status: str | None,
) -> bool:
    """Return True iff shipment is active (not delivered) and ETA > promised_date."""
    if status == "delivered":
        return False
    if eta is None or promised_date is None:
        return False
    try:
        return parse_utc_timestamp(eta) > parse_utc_timestamp(promised_date)
    except (TypeError, ValueError):
        return False


def _safe_parse_utc(value: str | datetime | None) -> datetime | None:
    if value is None:
        return None
    try:
        return parse_utc_timestamp(value)
    except (TypeError, ValueError):
        return None


def compute_delay_risk_score(
    *,
    status: str | None,
    eta: str | datetime | None = None,
    promised_date: str | datetime | None = None,
    ref_time: str | datetime | None = None,
    event_time: str | datetime | None = None,
    avg_speed_kmh: float | None = None,
    baseline_speed_kmh: float = DEFAULT_SPEED_KMH,
) -> int:
    """Compute a deterministic rule-based delay risk score in [0, 100].

    Weights:
      - ETA vs promised_date SLA (0..50 pts)
      - Dwell / stuck hours in current status (0..30 pts)
      - Carrier speed deficit below baseline (0..20 pts)
    """
    if status == "delivered":
        return 0

    sla_pts = 0.0
    eta_dt = _safe_parse_utc(eta)
    promised_dt = _safe_parse_utc(promised_date)
    if eta_dt is not None and promised_dt is not None:
        overrun_hours = (eta_dt - promised_dt).total_seconds() / 3600.0
        if overrun_hours > 0.0:
            sla_pts = min(50.0, 30.0 + overrun_hours * 1.5)
        elif overrun_hours > -12.0:
            sla_pts = ((12.0 + overrun_hours) / 12.0) * 15.0

    dwell_pts = 0.0
    ref_dt = _safe_parse_utc(ref_time)
    event_dt = _safe_parse_utc(event_time)
    if ref_dt is not None and event_dt is not None:
        dwell_hours = max(0.0, (ref_dt - event_dt).total_seconds() / 3600.0)
        if status in ("at_port", "customs"):
            if dwell_hours >= 48.0:
                dwell_pts = 30.0
            elif dwell_hours >= 24.0:
                dwell_pts = 15.0 + ((dwell_hours - 24.0) / 24.0) * 15.0
            elif dwell_hours >= 12.0:
                dwell_pts = ((dwell_hours - 12.0) / 12.0) * 15.0
        else:
            if dwell_hours >= 48.0:
                dwell_pts = 25.0
            elif dwell_hours >= 24.0:
                dwell_pts = ((dwell_hours - 24.0) / 24.0) * 25.0

    speed_pts = 0.0
    valid_speed = _positive_finite(avg_speed_kmh)
    valid_base = _positive_finite(baseline_speed_kmh)
    if valid_speed is not None and valid_base is not None and valid_speed < valid_base:
        deficit_ratio = (valid_base - valid_speed) / valid_base
        speed_pts = min(20.0, deficit_ratio * 60.0)

    return min(100, max(0, int(round(sla_pts + dwell_pts + speed_pts))))


def evaluate_risk_score_accuracy(
    records: Iterable[Mapping[str, Any]],
    threshold: int = 50,
) -> dict[str, Any]:
    """Evaluate binary delay prediction accuracy for delay_risk_score >= threshold."""
    if isinstance(threshold, bool) or not isinstance(threshold, int) or threshold < 0 or threshold > 100:
        raise ValueError(f"threshold must be an integer in [0, 100], got {threshold!r}.")

    tp = fp = tn = fn = 0
    for rec in records:
        score = rec.get("delay_risk_score")
        actual_late = bool(rec.get("actual_late"))
        if score is None or isinstance(score, bool):
            continue
        predicted_late = float(score) >= threshold
        if predicted_late and actual_late:
            tp += 1
        elif predicted_late and not actual_late:
            fp += 1
        elif not predicted_late and not actual_late:
            tn += 1
        else:
            fn += 1

    total = tp + fp + tn + fn
    accuracy = (tp + tn) / total if total > 0 else 0.0
    precision = tp / (tp + fp) if (tp + fp) > 0 else 0.0
    recall = tp / (tp + fn) if (tp + fn) > 0 else 0.0
    f1 = (2.0 * precision * recall / (precision + recall)) if (precision + recall) > 0 else 0.0

    return {
        "threshold": threshold,
        "total": total,
        "actual_late_count": tp + fn,
        "predicted_high_risk_count": tp + fp,
        "tp": tp,
        "fp": fp,
        "tn": tn,
        "fn": fn,
        "accuracy": round(accuracy, 4),
        "precision": round(precision, 4),
        "recall": round(recall, 4),
        "f1": round(f1, 4),
    }
