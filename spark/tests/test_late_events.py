"""
Tests for the core rules of stream_job.py. They call process_batch() directly
on small in-memory batches, so no streaming is needed.

Run from the spark/ folder:  pytest tests/ -v
"""
import sys
from datetime import datetime
from pathlib import Path

import pytest

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
import config  # noqa: E402
import stream_job  # noqa: E402
from spark_session import get_spark  # noqa: E402


@pytest.fixture(scope="module")
def spark():
    s = get_spark("tests")
    yield s
    s.stop()


@pytest.fixture
def tables(spark, tmp_path, monkeypatch):
    """Point the job at empty temp tables so real data is never touched."""
    monkeypatch.setattr(config, "SILVER_EVENTS", tmp_path / "events")
    monkeypatch.setattr(config, "SILVER_STATUS", tmp_path / "status")
    stream_job.ensure_tables(spark)
    return tmp_path


def make_events(spark, rows):
    return spark.createDataFrame(rows, schema=stream_job.EVENT_SCHEMA)


def read_status(spark, shipment_id):
    rows = (spark.read.format("delta").load(str(config.SILVER_STATUS))
            .filter(f"shipment_id = '{shipment_id}'").collect())
    return rows[0] if rows else None


def test_late_event_does_not_overwrite_newer_status(spark, tables):
    """Core requirement: port_at arrives AFTER delivered, status must stay delivered."""
    on_time = make_events(spark, [
        ("e1", "S001", "picked_up", datetime(2026, 11, 20, 8, 0), "Alexandria"),
        ("e2", "S001", "delivered", datetime(2026, 11, 20, 12, 0), "Cairo"),
    ])
    stream_job.process_batch(on_time, 0)

    late = make_events(spark, [
        ("e3", "S001", "at_port", datetime(2026, 11, 20, 9, 0), "Alexandria"),
    ])
    stream_job.process_batch(late, 1)

    row = read_status(spark, "S001")
    assert row.status == "delivered"
    assert row.event_time == datetime(2026, 11, 20, 12, 0)


def test_newer_event_updates_status(spark, tables):
    stream_job.process_batch(make_events(spark, [
        ("e1", "S002", "picked_up", datetime(2026, 11, 20, 8, 0), "Alexandria"),
    ]), 0)
    stream_job.process_batch(make_events(spark, [
        ("e2", "S002", "customs", datetime(2026, 11, 20, 10, 0), "Port Said"),
    ]), 1)

    row = read_status(spark, "S002")
    assert row.status == "customs"
    assert row.last_event_id == "e2"


def test_several_events_for_same_shipment_in_one_batch(spark, tables):
    """Without latest_per_shipment, MERGE would fail here. Newest event must win."""
    batch = make_events(spark, [
        ("e1", "S003", "picked_up", datetime(2026, 11, 20, 8, 0), "Alexandria"),
        ("e2", "S003", "delivered", datetime(2026, 11, 20, 15, 0), "Cairo"),
        ("e3", "S003", "customs", datetime(2026, 11, 20, 11, 0), "Port Said"),
    ])
    stream_job.process_batch(batch, 0)

    row = read_status(spark, "S003")
    assert row.status == "delivered"


def test_replayed_batch_creates_no_duplicate_events(spark, tables):
    """If a batch is replayed after a crash, event rows must not double."""
    batch = make_events(spark, [
        ("e1", "S004", "picked_up", datetime(2026, 11, 20, 8, 0), "Alexandria"),
        ("e2", "S004", "at_port", datetime(2026, 11, 20, 9, 0), "Alexandria"),
    ])
    stream_job.process_batch(batch, 0)
    stream_job.process_batch(batch, 0)  # replay the same batch

    count = spark.read.format("delta").load(str(config.SILVER_EVENTS)).count()
    assert count == 2
