"""Evaluate rule-based delay_risk_score accuracy against historical completed shipments."""
from __future__ import annotations

import argparse
import json
from collections import defaultdict
from datetime import timedelta
from pathlib import Path
from typing import Any

from spark.batch_config import DEFAULT_SPEED_KMH, build_batch_paths, is_remote_uri
from spark.eta_math import (
    compute_delay_risk_score,
    compute_eta,
    estimate_carrier_lane_speeds,
    evaluate_risk_score_accuracy,
    haversine_km,
    parse_utc_timestamp,
)


def _load_jsonl(path: Path) -> list[dict[str, Any]]:
    with open(path, "r", encoding="utf-8") as fh:
        return [json.loads(line) for line in fh if line.strip()]


def evaluate_backfill_accuracy(
    data_dir: str | Path | None = None,
    threshold: int = 50,
    lookback_before_delivery_hours: float = 3.0,
) -> dict[str, Any]:
    """Score delivered backfill shipments just before final delivery and compare vs actual lateness."""
    paths = build_batch_paths(data_dir=data_dir)
    if is_remote_uri(paths.data_dir):
        raise ValueError(f"evaluate_backfill_accuracy supports local JSONL paths only, got {paths.data_dir!r}.")
    shipments_file = Path(paths.bronze_batch_dir) / "shipments.json"
    events_dir = Path(paths.bronze_events_dir)
    gps_dir = Path(paths.bronze_gps_dir)

    if not shipments_file.exists():
        raise FileNotFoundError(f"Missing shipments file: {shipments_file}")
    if not events_dir.exists() or not any(events_dir.glob("*.json")):
        raise FileNotFoundError(f"Missing events JSON files in: {events_dir}")

    shipments = {s["shipment_id"]: s for s in _load_jsonl(shipments_file)}

    events_by_shp: dict[str, list[dict[str, Any]]] = defaultdict(list)
    for file in sorted(events_dir.glob("*.json")):
        for ev in _load_jsonl(file):
            events_by_shp[ev["shipment_id"]].append(ev)

    gps_by_shp: dict[str, list[dict[str, Any]]] = defaultdict(list)
    if gps_dir.exists():
        for file in sorted(gps_dir.glob("*.json")):
            for gp in _load_jsonl(file):
                gps_by_shp[gp["shipment_id"]].append(gp)

    completed_trips: list[tuple[Any, str, dict[str, Any]]] = []
    delivered_shipments: list[tuple[str, dict[str, Any], Any, list[dict[str, Any]]]] = []
    for sid, shp in shipments.items():
        ev_list = sorted(events_by_shp.get(sid, []), key=lambda e: e["event_time"])
        delivered_evs = [e for e in ev_list if e.get("status") == "delivered"]
        if not delivered_evs:
            continue
        delivered_dt = parse_utc_timestamp(delivered_evs[0]["event_time"])
        delivered_shipments.append((sid, shp, delivered_dt, ev_list))

        moving_speeds = [
            float(g["speed_kmh"])
            for g in gps_by_shp.get(sid, [])
            if g.get("speed_kmh") is not None and float(g["speed_kmh"]) > 0.0
        ]
        if moving_speeds:
            completed_trips.append(
                (
                    delivered_dt,
                    sid,
                    {
                        "carrier_id": shp["carrier_id"],
                        "lane": shp["lane"],
                        "speed_kmh": sum(moving_speeds) / len(moving_speeds),
                    },
                )
            )
        else:
            picked_evs = [e for e in ev_list if e.get("status") == "picked_up"]
            if picked_evs:
                hours = (delivered_dt - parse_utc_timestamp(picked_evs[0]["event_time"])).total_seconds() / 3600.0
                if hours > 0:
                    dist_km = haversine_km(
                        shp["origin_lat"], shp["origin_lon"], shp["dest_lat"], shp["dest_lon"]
                    )
                    completed_trips.append(
                        (
                            delivered_dt,
                            sid,
                            {
                                "carrier_id": shp["carrier_id"],
                                "lane": shp["lane"],
                                "distance_km": dist_km,
                                "transit_hours": hours,
                            },
                        )
                    )

    eval_records: list[dict[str, Any]] = []
    for sid, shp, delivered_dt, ev_list in delivered_shipments:
        promised_dt = parse_utc_timestamp(shp["promised_date"])
        actual_late = delivered_dt > promised_dt

        # Pre-delivery checkpoint: lookback before delivery (or last status event before delivery)
        pre_events = [e for e in ev_list if e.get("status") != "delivered"]
        if not pre_events:
            continue
        checkpoint_dt = delivered_dt - timedelta(hours=lookback_before_delivery_hours)
        active_events = [e for e in pre_events if parse_utc_timestamp(e["event_time"]) <= checkpoint_dt]
        current_ev = active_events[-1] if active_events else pre_events[-1]
        ref_dt = max(checkpoint_dt, parse_utc_timestamp(current_ev["event_time"]))

        # Point-in-time speed lookup: only trips completed by ref_dt (excluding the evaluated shipment)
        prior_trips = [
            trip for done_dt, trip_sid, trip in completed_trips if done_dt <= ref_dt and trip_sid != sid
        ]
        speed_lookup = estimate_carrier_lane_speeds(prior_trips, default_speed_kmh=DEFAULT_SPEED_KMH)

        pings = sorted(
            [g for g in gps_by_shp.get(sid, []) if parse_utc_timestamp(g["ping_time"]) <= ref_dt],
            key=lambda g: g["ping_time"],
        )
        if pings:
            cur_lat, cur_lon = pings[-1]["lat"], pings[-1]["lon"]
        else:
            cur_lat, cur_lon = shp["origin_lat"], shp["origin_lon"]

        avg_speed, _ = speed_lookup.resolve(shp["carrier_id"], shp["lane"])
        eta = compute_eta(
            ref_dt,
            cur_lat,
            cur_lon,
            shp["dest_lat"],
            shp["dest_lon"],
            avg_speed,
        )
        score = compute_delay_risk_score(
            status=current_ev["status"],
            eta=eta,
            promised_date=promised_dt,
            ref_time=ref_dt,
            event_time=current_ev["event_time"],
            avg_speed_kmh=avg_speed,
        )
        eval_records.append({"shipment_id": sid, "delay_risk_score": score, "actual_late": actual_late})

    return evaluate_risk_score_accuracy(eval_records, threshold=threshold)


def main() -> None:
    parser = argparse.ArgumentParser(description="Evaluate rule-based delay_risk_score accuracy on backfill")
    parser.add_argument("--data-dir", default=None, help="Override data directory (default TOWER_DATA_DIR or ./data)")
    parser.add_argument("--threshold", type=int, default=40, help="Risk score threshold [0..100]")
    args = parser.parse_args()

    metrics = evaluate_backfill_accuracy(data_dir=args.data_dir, threshold=args.threshold)
    print(f"Delay Risk Score Evaluation (threshold={metrics['threshold']}): {metrics}")


if __name__ == "__main__":
    main()
