"""
Tests for Role 2 streaming jobs (stream_job.py, gps_job.py, config.py, spark_session.py).
Calls process_batch() directly on in-memory DataFrames so tests stay fast and deterministic.

Run from repo root: pytest spark/tests/test_late_events.py -v
"""
from datetime import datetime, timezone

import pytest
from pyspark.sql import functions as F

from spark import batch_config, config, gps_job, spark_session, stream_job
from spark.spark_session import ensure_delta_table, get_spark


@pytest.fixture(scope="module")
def spark():
    s = get_spark("tests-streaming")
    yield s
    s.stop()


@pytest.fixture
def tables(spark, tmp_path, monkeypatch):
    """Point streaming jobs at isolated temp Delta tables so real data is never touched."""
    monkeypatch.setattr(config, "SILVER_EVENTS", tmp_path / "shipment_events")
    monkeypatch.setattr(config, "SILVER_STATUS", tmp_path / "shipment_status")
    monkeypatch.setattr(config, "SILVER_LAST_PING", tmp_path / "last_ping")
    stream_job.ensure_tables(spark)
    gps_job.ensure_table(spark)
    return tmp_path


def make_events(spark, rows):
    return spark.createDataFrame(rows, schema=stream_job.EVENT_SCHEMA)


def make_pings(spark, rows):
    return spark.createDataFrame(rows, schema=gps_job.GPS_SCHEMA)


def read_status(spark, shipment_id):
    rows = (
        spark.read.format("delta")
        .load(config.to_spark_uri(config.SILVER_STATUS))
        .filter(F.col("shipment_id") == shipment_id)
        .collect()
    )
    return rows[0] if rows else None


def read_last_ping(spark, shipment_id):
    rows = (
        spark.read.format("delta")
        .load(config.to_spark_uri(config.SILVER_LAST_PING))
        .filter(F.col("shipment_id") == shipment_id)
        .collect()
    )
    return rows[0] if rows else None


def test_late_event_does_not_overwrite_newer_status(spark, tables):
    """Late status event (older event_time) must not overwrite a newer state."""
    on_time = make_events(spark, [
        ("e1", "S001", "picked_up", datetime(2026, 11, 20, 8, 0), "Alexandria", datetime(2026, 11, 20, 8, 0, 5)),
        ("e2", "S001", "delivered", datetime(2026, 11, 20, 12, 0), "Cairo", datetime(2026, 11, 20, 12, 0, 10)),
    ])
    stream_job.process_batch(on_time, 0)

    late = make_events(spark, [
        ("e3", "S001", "at_port", datetime(2026, 11, 20, 9, 0), "Alexandria", datetime(2026, 11, 20, 15, 0)),
    ])
    stream_job.process_batch(late, 1)

    row = read_status(spark, "S001")
    assert row.status == "delivered"
    assert row.event_time.replace(tzinfo=None) == datetime(2026, 11, 20, 12, 0)
    assert row.ingest_time.replace(tzinfo=None) == datetime(2026, 11, 20, 12, 0, 10)


def test_newer_event_updates_status(spark, tables):
    stream_job.process_batch(make_events(spark, [
        ("e1", "S002", "picked_up", datetime(2026, 11, 20, 8, 0), "Alexandria", datetime(2026, 11, 20, 8, 0, 5)),
    ]), 0)
    stream_job.process_batch(make_events(spark, [
        ("e2", "S002", "customs", datetime(2026, 11, 20, 10, 0), "Port Said", datetime(2026, 11, 20, 10, 0, 8)),
    ]), 1)

    row = read_status(spark, "S002")
    assert row.status == "customs"
    assert row.last_event_id == "e2"
    assert row.ingest_time.replace(tzinfo=None) == datetime(2026, 11, 20, 10, 0, 8)


def test_several_events_for_same_shipment_in_one_batch(spark, tables):
    """Multiple events for one shipment in the same batch resolve cleanly to the newest."""
    batch = make_events(spark, [
        ("e1", "S003", "picked_up", datetime(2026, 11, 20, 8, 0), "Alexandria", datetime(2026, 11, 20, 8, 0, 2)),
        ("e2", "S003", "delivered", datetime(2026, 11, 20, 15, 0), "Cairo", datetime(2026, 11, 20, 15, 0, 2)),
        ("e3", "S003", "customs", datetime(2026, 11, 20, 11, 0), "Port Said", datetime(2026, 11, 20, 11, 0, 2)),
    ])
    stream_job.process_batch(batch, 0)

    row = read_status(spark, "S003")
    assert row.status == "delivered"
    assert row.last_event_id == "e2"


def test_replayed_and_in_batch_duplicate_events_are_deduped(spark, tables):
    """Both cross-batch replays and in-batch duplicate event_ids must not fail or double-insert."""
    batch = make_events(spark, [
        ("e1", "S004", "picked_up", datetime(2026, 11, 20, 8, 0), "Alexandria", datetime(2026, 11, 20, 8, 0, 2)),
        ("e1", "S004", "picked_up", datetime(2026, 11, 20, 8, 0), "Alexandria", datetime(2026, 11, 20, 8, 2, 0)),
        ("e2", "S004", "at_port", datetime(2026, 11, 20, 9, 0), "Alexandria", datetime(2026, 11, 20, 9, 0, 4)),
    ])
    stream_job.process_batch(batch, 0)
    stream_job.process_batch(batch, 1)

    count = spark.read.format("delta").load(config.to_spark_uri(config.SILVER_EVENTS)).count()
    assert count == 2
    assert read_status(spark, "S004").status == "at_port"


def test_null_event_time_and_empty_batch_are_guarded(spark, tables):
    """Null event_time must not poison status; empty batches are safe no-ops."""
    empty = make_events(spark, [])
    stream_job.process_batch(empty, 0)

    bad_time = make_events(spark, [
        ("e-null", "S005", "picked_up", None, "Alexandria", datetime(2026, 11, 20, 8, 0, 1)),
    ])
    stream_job.process_batch(bad_time, 1)
    assert read_status(spark, "S005") is None

    valid = make_events(spark, [
        ("e-valid", "S005", "at_port", datetime(2026, 11, 20, 9, 0), "Alexandria", datetime(2026, 11, 20, 9, 0, 5)),
    ])
    stream_job.process_batch(valid, 2)
    assert read_status(spark, "S005").status == "at_port"


def test_gps_latest_and_late_ping_guard(spark, tables):
    """GPS MERGE picks latest in-batch ping, rejects late/null pings, and ignores empty batches."""
    gps_job.process_batch(make_pings(spark, []), 0)

    batch1 = make_pings(spark, [
        ("S010", 31.20, 29.92, 55.0, datetime(2026, 11, 20, 10, 0), datetime(2026, 11, 20, 10, 0, 3)),
        ("S010", 30.80, 31.00, 62.0, datetime(2026, 11, 20, 12, 0), datetime(2026, 11, 20, 12, 0, 4)),
        ("S011", 30.00, 31.00, 10.0, None, datetime(2026, 11, 20, 12, 0, 5)),
    ])
    gps_job.process_batch(batch1, 1)

    late_ping = make_pings(spark, [
        ("S010", 31.10, 29.95, 40.0, datetime(2026, 11, 20, 11, 0), datetime(2026, 11, 20, 14, 0, 0)),
    ])
    gps_job.process_batch(late_ping, 2)

    s010 = read_last_ping(spark, "S010")
    assert s010.lat == pytest.approx(30.80)
    assert s010.ping_time.replace(tzinfo=None) == datetime(2026, 11, 20, 12, 0)
    assert read_last_ping(spark, "S011") is None


def test_ensure_delta_table_refuses_non_empty_non_delta_dir(spark, tmp_path):
    """Guard against wiping non-Delta folders."""
    non_delta = tmp_path / "important_dir"
    non_delta.mkdir()
    (non_delta / "keep.txt").write_text("do not delete", encoding="utf-8")

    with pytest.raises(RuntimeError, match="non-Delta"):
        ensure_delta_table(spark, non_delta, stream_job.EVENT_SCHEMA)


def test_streaming_paths_follow_data_contract_and_remote_uris():
    """Verify seam paths align with batch_config and empty env/abfss handling."""
    assert str(config.BRONZE_EVENTS).replace("\\", "/").endswith("bronze/stream/events")
    assert str(config.BRONZE_GPS).replace("\\", "/").endswith("bronze/stream/gps")

    remote_paths = batch_config.build_batch_paths(data_dir="abfss://lake@acct.dfs.core.windows.net/")
    assert remote_paths.bronze_events_dir == "abfss://lake@acct.dfs.core.windows.net/bronze/stream/events"
    assert remote_paths.bronze_gps_dir == "abfss://lake@acct.dfs.core.windows.net/bronze/stream/gps"
    assert batch_config.is_remote_uri(remote_paths.bronze_events_dir)
    assert spark_session.get_spark is not None


def test_stream_job_creates_full_11_column_status_table(spark, tables):
    """stream_job must create silver/shipment_status with all 11 canonical columns,
    initialising Role-3-owned columns to NULL/false defaults."""
    stream_job.process_batch(
        make_events(spark, [
            ("e1", "S001", "picked_up", datetime(2026, 11, 20, 8, 0), "Alexandria", datetime(2026, 11, 20, 8, 0, 5)),
        ]),
        0,
    )

    cols = spark.read.format("delta").load(config.to_spark_uri(config.SILVER_STATUS)).columns
    expected = [
        "shipment_id",
        "status",
        "event_time",
        "location",
        "last_event_id",
        "ingest_time",
        "promised_date",
        "avg_speed_kmh",
        "ETA",
        "at_risk",
        "delay_risk_score",
    ]
    assert set(cols) == set(expected), f"columns={cols}"
    row = read_status(spark, "S001")
    assert row.status == "picked_up"
    assert row.location == "Alexandria"
    assert row.last_event_id == "e1"
    # Role-3-owned columns are NULL/false until eta_job enriches
    assert row.promised_date is None
    assert row.avg_speed_kmh is None
    assert row.ETA is None
    assert row.at_risk is False
    assert row.delay_risk_score is None
