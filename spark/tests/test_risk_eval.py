import json
from pathlib import Path

import pytest

from spark.risk_eval import evaluate_backfill_accuracy


def _write_jsonl(path: Path, rows: list[dict]) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    with open(path, "w", encoding="utf-8") as fh:
        for row in rows:
            fh.write(json.dumps(row) + "\n")


def test_evaluate_backfill_accuracy_raises_when_missing(tmp_path: Path):
    with pytest.raises(FileNotFoundError):
        evaluate_backfill_accuracy(data_dir=tmp_path)


def test_evaluate_backfill_accuracy_scores_completed_trips_before_delivery(tmp_path: Path):
    shipments = [
        {
            # FastLine: arrives well before promised_date
            "shipment_id": "S1",
            "origin_port_id": "ALX",
            "origin": "Alexandria",
            "origin_lat": 31.20,
            "origin_lon": 29.92,
            "destination": "Cairo",
            "dest_lat": 30.04,
            "dest_lon": 31.24,
            "carrier_id": "C1",
            "lane": "Alexandria-Cairo",
            "pickup_time": "2026-12-01T08:00:00Z",
            "promised_date": "2026-12-06T08:00:00Z",
        },
        {
            # SlowWave stuck 60h at customs -> late delivery and high pre-delivery risk score
            "shipment_id": "S2",
            "origin_port_id": "ALX",
            "origin": "Alexandria",
            "origin_lat": 31.20,
            "origin_lon": 29.92,
            "destination": "Cairo",
            "dest_lat": 30.04,
            "dest_lon": 31.24,
            "carrier_id": "C4",
            "lane": "Alexandria-Cairo",
            "pickup_time": "2026-12-01T08:00:00Z",
            "promised_date": "2026-12-04T08:00:00Z",
        },
    ]
    events = [
        {"shipment_id": "S1", "status": "picked_up", "event_time": "2026-12-01T08:00:00Z", "ingest_time": "2026-12-01T08:00:05Z"},
        {"shipment_id": "S1", "status": "customs", "event_time": "2026-12-02T00:00:00Z", "ingest_time": "2026-12-02T00:00:05Z"},
        {"shipment_id": "S1", "status": "out_for_delivery", "event_time": "2026-12-02T08:00:00Z", "ingest_time": "2026-12-02T08:00:05Z"},
        {"shipment_id": "S1", "status": "delivered", "event_time": "2026-12-02T11:00:00Z", "ingest_time": "2026-12-02T11:00:05Z"},
        {"shipment_id": "S2", "status": "picked_up", "event_time": "2026-12-01T08:00:00Z", "ingest_time": "2026-12-01T08:00:05Z"},
        {"shipment_id": "S2", "status": "customs", "event_time": "2026-12-01T20:00:00Z", "ingest_time": "2026-12-01T20:00:05Z"},
        {"shipment_id": "S2", "status": "out_for_delivery", "event_time": "2026-12-04T12:00:00Z", "ingest_time": "2026-12-04T12:00:05Z"},
        {"shipment_id": "S2", "status": "delivered", "event_time": "2026-12-04T18:00:00Z", "ingest_time": "2026-12-04T18:00:05Z"},
    ]
    gps = [
        {"shipment_id": "S1", "lat": 30.80, "lon": 30.50, "speed_kmh": 62.0, "ping_time": "2026-12-02T08:30:00Z", "ingest_time": "2026-12-02T08:30:05Z"},
        {"shipment_id": "S2", "lat": 31.20, "lon": 29.92, "speed_kmh": 0.0, "ping_time": "2026-12-04T10:00:00Z", "ingest_time": "2026-12-04T10:00:05Z"},
        {"shipment_id": "S2", "lat": 31.10, "lon": 30.00, "speed_kmh": 40.0, "ping_time": "2026-12-04T12:00:00Z", "ingest_time": "2026-12-04T12:00:05Z"},
    ]
    _write_jsonl(tmp_path / "bronze" / "batch" / "shipments.json", shipments)
    _write_jsonl(tmp_path / "bronze" / "stream" / "events" / "events_000001.json", events)
    _write_jsonl(tmp_path / "bronze" / "stream" / "gps" / "gps_000001.json", gps)

    metrics = evaluate_backfill_accuracy(data_dir=tmp_path, threshold=40)
    assert metrics["total"] == 2
    assert metrics["actual_late_count"] == 1
    assert metrics["accuracy"] == pytest.approx(1.0)


def test_evaluate_backfill_uses_ref_clock_for_silent_gps_and_excludes_future_trips(tmp_path: Path):
    shipments = [
        {
            # Earlier shipment goes silent on Dec 1 at origin, delivered late on Dec 4
            "shipment_id": "S_SILENT",
            "origin_port_id": "ALX",
            "origin": "Alexandria",
            "origin_lat": 31.20,
            "origin_lon": 29.92,
            "destination": "Cairo",
            "dest_lat": 30.04,
            "dest_lon": 31.24,
            "carrier_id": "C_NEW",
            "lane": "Alexandria-Cairo",
            "pickup_time": "2026-12-01T08:00:00Z",
            "promised_date": "2026-12-03T12:00:00Z",
        },
        {
            # Future completed trip on Dec 10 with anomalous 200 km/h speed must NOT leak back to Dec 4
            "shipment_id": "S_FUTURE",
            "origin_port_id": "ALX",
            "origin": "Alexandria",
            "origin_lat": 31.20,
            "origin_lon": 29.92,
            "destination": "Cairo",
            "dest_lat": 30.04,
            "dest_lon": 31.24,
            "carrier_id": "C_NEW",
            "lane": "Alexandria-Cairo",
            "pickup_time": "2026-12-09T08:00:00Z",
            "promised_date": "2026-12-12T08:00:00Z",
        },
    ]
    events = [
        {"shipment_id": "S_SILENT", "status": "picked_up", "event_time": "2026-12-01T08:00:00Z", "ingest_time": "2026-12-01T08:00:05Z"},
        {"shipment_id": "S_SILENT", "status": "delivered", "event_time": "2026-12-04T12:00:00Z", "ingest_time": "2026-12-04T12:00:05Z"},
        {"shipment_id": "S_FUTURE", "status": "picked_up", "event_time": "2026-12-09T08:00:00Z", "ingest_time": "2026-12-09T08:00:05Z"},
        {"shipment_id": "S_FUTURE", "status": "delivered", "event_time": "2026-12-10T08:00:00Z", "ingest_time": "2026-12-10T08:00:05Z"},
    ]
    gps = [
        {"shipment_id": "S_SILENT", "lat": 31.20, "lon": 29.92, "speed_kmh": 60.0, "ping_time": "2026-12-01T10:00:00Z", "ingest_time": "2026-12-01T10:00:05Z"},
        {"shipment_id": "S_FUTURE", "lat": 30.80, "lon": 30.50, "speed_kmh": 200.0, "ping_time": "2026-12-09T12:00:00Z", "ingest_time": "2026-12-09T12:00:05Z"},
    ]
    _write_jsonl(tmp_path / "bronze" / "batch" / "shipments.json", shipments)
    _write_jsonl(tmp_path / "bronze" / "stream" / "events" / "events_000001.json", events)
    _write_jsonl(tmp_path / "bronze" / "stream" / "gps" / "gps_000001.json", gps)

    metrics = evaluate_backfill_accuracy(data_dir=tmp_path, threshold=40)
    assert metrics["total"] == 2
    assert metrics["actual_late_count"] == 1
    assert metrics["tp"] == 1
    assert metrics["fn"] == 0
