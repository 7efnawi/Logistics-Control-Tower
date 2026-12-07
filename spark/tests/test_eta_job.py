import json
import math
from datetime import datetime, timezone
from pathlib import Path

import pytest
from pyspark.sql import SparkSession
from pyspark.sql import functions as F

from spark.batch_config import DEFAULT_SPEED_KMH, get_batch_spark, to_spark_uri
from spark.eta_job import run_eta_job
from spark.eta_math import compute_delay_risk_score


@pytest.fixture(scope="module")
def spark():
    session = get_batch_spark(app_name="test-eta-job", shuffle_partitions=2)
    yield session
    session.stop()


def _write_jsonl(path: Path, rows: list[dict]) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    with open(path, "w", encoding="utf-8") as fh:
        for row in rows:
            fh.write(json.dumps(row) + "\n")


def test_active_and_delivered_eta_at_risk_before_promised_date(spark, tmp_path: Path):
    shipments = [
        {
            "shipment_id": "S000001",
            "origin_port_id": "ALX",
            "origin": "Alexandria",
            "origin_lat": 31.20,
            "origin_lon": 29.92,
            "destination": "Cairo",
            "dest_lat": 30.04,
            "dest_lon": 31.24,
            "carrier_id": "C4",
            "lane": "Alexandria-Cairo",
            "pickup_time": "2026-11-30T08:00:00Z",
            "promised_date": "2026-11-30T11:00:00Z",  # delivered late historically
        },
        {
            "shipment_id": "S000002",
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
            "promised_date": "2026-12-01T13:00:00Z",  # 3h left at 10:00Z, ~4.5h needed -> at_risk!
        },
    ]
    events = [
        {"shipment_id": "S000001", "status": "picked_up", "event_time": "2026-11-30T08:00:00Z", "ingest_time": "2026-11-30T08:00:05Z"},
        {"shipment_id": "S000001", "status": "delivered", "event_time": "2026-11-30T14:00:00Z", "ingest_time": "2026-11-30T14:00:05Z"},
        {"shipment_id": "S000002", "status": "picked_up", "event_time": "2026-12-01T08:00:00Z", "ingest_time": "2026-12-01T08:00:05Z"},
    ]
    gps = [
        {"shipment_id": "S000001", "lat": 30.60, "lon": 30.50, "speed_kmh": 40.0, "ping_time": "2026-11-30T10:00:00Z", "ingest_time": "2026-11-30T10:00:05Z"},
        # Stopped ping (0.0) must not drag down C4's moving average speed
        {"shipment_id": "S000001", "lat": 30.60, "lon": 30.50, "speed_kmh": 0.0, "ping_time": "2026-11-30T11:00:00Z", "ingest_time": "2026-11-30T11:00:05Z"},
        {"shipment_id": "S000002", "lat": 31.20, "lon": 29.92, "speed_kmh": 40.0, "ping_time": "2026-12-01T10:00:00Z", "ingest_time": "2026-12-01T10:00:05Z"},
    ]

    _write_jsonl(tmp_path / "bronze" / "batch" / "shipments.json", shipments)
    _write_jsonl(tmp_path / "bronze" / "stream" / "events" / "events_000001.json", events)
    _write_jsonl(tmp_path / "bronze" / "stream" / "gps" / "gps_000001.json", gps)

    run_eta_job(data_dir=tmp_path, spark=spark)

    result = {
        r["shipment_id"]: r.asDict()
        for r in spark.read.format("delta").load(to_spark_uri(tmp_path / "silver" / "shipment_status")).collect()
    }

    assert set(result.keys()) == {"S000001", "S000002"}

    # Delivered shipment must never be flagged at risk and has null ETA and 0 risk score
    assert result["S000001"]["status"] == "delivered"
    assert result["S000001"]["at_risk"] is False
    assert result["S000001"]["ETA"] is None
    assert result["S000001"]["delay_risk_score"] == 0

    # Active shipment flagged at_risk BEFORE promised_date (10:00Z < 13:00Z, ETA ~ 14:31Z)
    s2 = result["S000002"]
    assert s2["status"] == "picked_up"
    assert s2["avg_speed_kmh"] == pytest.approx(40.0)
    assert s2["at_risk"] is True
    assert s2["ETA"] is not None
    assert s2["promised_date"] is not None
    assert s2["ETA"] > s2["promised_date"]
    expected_s2_score = compute_delay_risk_score(
        status="picked_up",
        eta=s2["ETA"].astimezone(timezone.utc),
        promised_date=s2["promised_date"].astimezone(timezone.utc),
        ref_time="2026-12-01T10:00:00Z",
        event_time=s2["event_time"].astimezone(timezone.utc),
        avg_speed_kmh=s2["avg_speed_kmh"],
    )
    assert s2["delay_risk_score"] == expected_s2_score
    assert 40 <= s2["delay_risk_score"] <= 100


def test_missing_last_ping_and_unseen_carrier_lane_fallbacks(spark, tmp_path: Path):
    shipments = [
        {
            "shipment_id": "S000010",
            "origin_port_id": "ALX",
            "origin": "Alexandria",
            "origin_lat": 31.20,
            "origin_lon": 29.92,
            "destination": "Cairo",
            "dest_lat": 30.04,
            "dest_lon": 31.24,
            "carrier_id": "C1",
            "lane": "Alexandria-Cairo",
            "pickup_time": "2026-11-30T08:00:00Z",
            "promised_date": "2026-11-30T20:00:00Z",
        },
        {
            "shipment_id": "S000011",
            "origin_port_id": "DAM",
            "origin": "Damietta",
            "origin_lat": 31.42,
            "origin_lon": 31.81,
            "destination": "Cairo",
            "dest_lat": 30.04,
            "dest_lon": 31.24,
            "carrier_id": "C1",
            "lane": "Damietta-Cairo",  # unseen lane for C1 -> carrier tier (62.0)
            "pickup_time": "2026-12-01T08:00:00Z",
            "promised_date": "2026-12-02T08:00:00Z",
        },
        {
            "shipment_id": "S000012",
            "origin_port_id": "PSD",
            "origin": "Port Said",
            "origin_lat": 31.26,
            "origin_lon": 32.30,
            "destination": "Asyut",
            "dest_lat": 27.18,
            "dest_lon": 31.18,
            "carrier_id": "C99",  # unseen carrier -> default tier (50.0)
            "lane": "Port Said-Asyut",
            "pickup_time": "2026-12-01T09:00:00Z",
            "promised_date": "2026-12-01T12:00:00Z",
        },
    ]
    events = [
        {"shipment_id": "S000010", "status": "picked_up", "event_time": "2026-11-30T08:00:00Z", "ingest_time": "2026-11-30T08:00:05Z"},
        {"shipment_id": "S000010", "status": "delivered", "event_time": "2026-11-30T12:00:00Z", "ingest_time": "2026-11-30T12:00:05Z"},
        {"shipment_id": "S000011", "status": "at_port", "event_time": "2026-12-01T10:00:00Z", "ingest_time": "2026-12-01T10:00:05Z"},
        {"shipment_id": "S000012", "status": "picked_up", "event_time": "2026-12-01T09:00:00Z", "ingest_time": "2026-12-01T09:00:05Z"},
    ]
    gps = [
        {"shipment_id": "S000010", "lat": 30.50, "lon": 30.50, "speed_kmh": 62.0, "ping_time": "2026-11-30T09:00:00Z", "ingest_time": "2026-11-30T09:00:05Z"},
    ]
    _write_jsonl(tmp_path / "bronze" / "batch" / "shipments.json", shipments)
    _write_jsonl(tmp_path / "bronze" / "stream" / "events" / "events_000001.json", events)
    _write_jsonl(tmp_path / "bronze" / "stream" / "gps" / "gps_000001.json", gps)

    run_eta_job(data_dir=tmp_path, spark=spark)

    result = {
        r["shipment_id"]: r.asDict()
        for r in spark.read.format("delta").load(to_spark_uri(tmp_path / "silver" / "shipment_status")).collect()
    }

    # S000011 has no GPS ping -> origin coords + Tier 2 carrier speed (62.0)
    assert result["S000011"]["avg_speed_kmh"] == pytest.approx(62.0)
    assert result["S000011"]["ETA"] is not None
    assert not math.isnan(result["S000011"]["avg_speed_kmh"])
    assert result["S000011"]["at_risk"] is False

    # S000012 has no GPS ping & unknown carrier -> Tier 3 default (50.0), >460 km in 3h window -> at_risk!
    assert result["S000012"]["avg_speed_kmh"] == pytest.approx(DEFAULT_SPEED_KMH)
    assert result["S000012"]["ETA"] is not None
    assert result["S000012"]["at_risk"] is True


def test_delta_merge_preserves_existing_streaming_status_and_event_time(spark, tmp_path: Path):
    shipments = [
        {
            "shipment_id": "S000020",
            "origin_port_id": "ALX",
            "origin": "Alexandria",
            "origin_lat": 31.20,
            "origin_lon": 29.92,
            "destination": "Cairo",
            "dest_lat": 30.04,
            "dest_lon": 31.24,
            "carrier_id": "C2",
            "lane": "Alexandria-Cairo",
            "pickup_time": "2026-12-01T08:00:00Z",
            "promised_date": "2026-12-01T12:00:00Z",
        }
    ]
    _write_jsonl(tmp_path / "bronze" / "batch" / "shipments.json", shipments)

    # Pre-seed silver/shipment_status & silver/last_ping Delta tables (Role 2 streaming outputs)
    status_df = spark.createDataFrame(
        [("S000020", "customs", "2026-12-01T10:30:00Z", "2026-12-01T10:30:05Z")],
        ["shipment_id", "status", "event_time", "ingest_time"],
    ).withColumn("event_time", F.to_timestamp("event_time")).withColumn("ingest_time", F.to_timestamp("ingest_time"))
    status_df.write.format("delta").mode("overwrite").save(to_spark_uri(tmp_path / "silver" / "shipment_status"))

    ping_df = spark.createDataFrame(
        [("S000020", 30.80, 30.40, 55.0, "2026-12-01T10:45:00Z", "2026-12-01T10:45:03Z")],
        ["shipment_id", "lat", "lon", "speed_kmh", "ping_time", "ingest_time"],
    ).withColumn("ping_time", F.to_timestamp("ping_time")).withColumn("ingest_time", F.to_timestamp("ingest_time"))
    ping_df.write.format("delta").mode("overwrite").save(to_spark_uri(tmp_path / "silver" / "last_ping"))

    run_eta_job(data_dir=tmp_path, spark=spark)

    row = spark.read.format("delta").load(to_spark_uri(tmp_path / "silver" / "shipment_status")).collect()[0].asDict()
    assert row["shipment_id"] == "S000020"
    assert row["status"] == "customs"
    assert row["event_time"].astimezone(timezone.utc) == datetime(2026, 12, 1, 10, 30, 0, tzinfo=timezone.utc)
    assert row["ETA"] is not None
    assert row["promised_date"] is not None
    assert row["at_risk"] is True


def test_delta_merge_enables_automerge_even_when_disabled_on_caller_session(spark, tmp_path: Path):
    shipments = [
        {
            "shipment_id": "S000025",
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
            "promised_date": "2026-12-01T12:00:00Z",
        }
    ]
    _write_jsonl(tmp_path / "bronze" / "batch" / "shipments.json", shipments)
    spark.createDataFrame(
        [("S000025", "at_port", "2026-12-01T09:00:00Z", "2026-12-01T09:00:05Z")],
        ["shipment_id", "status", "event_time", "ingest_time"],
    ).withColumn("event_time", F.to_timestamp("event_time")).withColumn("ingest_time", F.to_timestamp("ingest_time")).write.format("delta").mode("overwrite").save(to_spark_uri(tmp_path / "silver" / "shipment_status"))

    spark.conf.set("spark.databricks.delta.schema.autoMerge.enabled", "false")
    rows = run_eta_job(data_dir=tmp_path, spark=spark)
    assert len(rows) == 1
    assert rows[0]["shipment_id"] == "S000025"
    assert rows[0]["ETA"] is not None


def test_batch_mode_updates_delivered_status_and_inserts_new_shipments(spark, tmp_path: Path):
    shipments = [
        {
            "shipment_id": "S000030",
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
            "promised_date": "2026-12-01T10:00:00Z",
        }
    ]
    events = [
        {"shipment_id": "S000030", "status": "picked_up", "event_time": "2026-12-01T08:00:00Z", "ingest_time": "2026-12-01T08:00:05Z"},
    ]
    _write_jsonl(tmp_path / "bronze" / "batch" / "shipments.json", shipments)
    _write_jsonl(tmp_path / "bronze" / "stream" / "events" / "events_000001.json", events)

    first_rows = {r["shipment_id"]: r for r in run_eta_job(data_dir=tmp_path, spark=spark, status_mode="batch")}
    assert first_rows["S000030"]["status"] == "picked_up"
    assert first_rows["S000030"]["at_risk"] is True

    # Simulate later delivery event + brand new shipment arriving in Bronze
    shipments.append(
        {
            "shipment_id": "S000031",
            "origin_port_id": "PSD",
            "origin": "Port Said",
            "origin_lat": 31.26,
            "origin_lon": 32.30,
            "destination": "Asyut",
            "dest_lat": 27.18,
            "dest_lon": 31.18,
            "carrier_id": "C1",
            "lane": "Port Said-Asyut",
            "pickup_time": "2026-12-01T11:00:00Z",
            "promised_date": "2026-12-01T13:00:00Z",
        }
    )
    events.extend(
        [
            {"shipment_id": "S000030", "status": "delivered", "event_time": "2026-12-01T11:00:00Z", "ingest_time": "2026-12-01T11:00:05Z"},
            {"shipment_id": "S000031", "status": "picked_up", "event_time": "2026-12-01T11:00:00Z", "ingest_time": "2026-12-01T11:00:05Z"},
        ]
    )
    _write_jsonl(tmp_path / "bronze" / "batch" / "shipments.json", shipments)
    _write_jsonl(tmp_path / "bronze" / "stream" / "events" / "events_000002.json", events[1:])

    second_rows = {r["shipment_id"]: r for r in run_eta_job(data_dir=tmp_path, spark=spark, status_mode="batch")}
    assert set(second_rows.keys()) == {"S000030", "S000031"}
    assert second_rows["S000030"]["status"] == "delivered"
    assert second_rows["S000030"]["at_risk"] is False
    assert second_rows["S000030"]["ETA"] is None
    assert second_rows["S000030"]["delay_risk_score"] == 0
    assert second_rows["S000031"]["status"] == "picked_up"
    assert second_rows["S000031"]["at_risk"] is True
    assert 0 < second_rows["S000031"]["delay_risk_score"] <= 100

    # Third batch with a stale earlier picked_up event for S000030 must NOT clobber delivered or its 0 score
    _write_jsonl(
        tmp_path / "bronze" / "stream" / "events" / "events_000003.json",
        [{"shipment_id": "S000030", "status": "picked_up", "event_time": "2026-12-01T08:00:00Z", "ingest_time": "2026-12-01T15:00:00Z"}],
    )
    # Remove events_000001/000002 so batch read only sees the stale S000030 event
    (tmp_path / "bronze" / "stream" / "events" / "events_000001.json").unlink()
    (tmp_path / "bronze" / "stream" / "events" / "events_000002.json").unlink()
    third_rows = {r["shipment_id"]: r for r in run_eta_job(data_dir=tmp_path, spark=spark, status_mode="batch")}
    assert third_rows["S000030"]["status"] == "delivered"
    assert third_rows["S000030"]["at_risk"] is False
    assert third_rows["S000030"]["ETA"] is None
    assert third_rows["S000030"]["delay_risk_score"] == 0


def test_run_eta_job_does_not_stop_active_caller_session(spark, tmp_path: Path):
    shipments = [
        {
            "shipment_id": "S000035",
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
            "promised_date": "2026-12-02T08:00:00Z",
        }
    ]
    events = [
        {"shipment_id": "S000035", "status": "picked_up", "event_time": "2026-12-01T08:00:00Z", "ingest_time": "2026-12-01T08:00:05Z"},
    ]
    _write_jsonl(tmp_path / "bronze" / "batch" / "shipments.json", shipments)
    _write_jsonl(tmp_path / "bronze" / "stream" / "events" / "events_000001.json", events)

    rows = run_eta_job(data_dir=tmp_path)
    assert len(rows) == 1
    assert SparkSession.getActiveSession() is not None
    assert spark.range(1).count() == 1


def test_run_eta_job_without_spark_returns_materialized_rows(spark, tmp_path: Path):
    # Stop active fixture session first so run_eta_job exercises creating & stopping its own session.
    spark.stop()
    shipments = [
        {
            "shipment_id": "S000040",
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
            "promised_date": "2026-12-02T08:00:00Z",
        }
    ]
    events = [
        {"shipment_id": "S000040", "status": "picked_up", "event_time": "2026-12-01T08:00:00Z", "ingest_time": "2026-12-01T08:00:05Z"},
    ]
    _write_jsonl(tmp_path / "bronze" / "batch" / "shipments.json", shipments)
    _write_jsonl(tmp_path / "bronze" / "stream" / "events" / "events_000001.json", events)

    rows = run_eta_job(data_dir=tmp_path)
    assert isinstance(rows, list)
    assert len(rows) == 1
    assert rows[0]["shipment_id"] == "S000040"
    assert rows[0]["ETA"] is not None


def test_eta_job_creates_full_11_column_schema_when_table_missing(tmp_path: Path):
    """eta_job must create silver/shipment_status with all 11 canonical columns
    when no table exists (eta_job runs before stream_job).

    Creates its own SparkSession so it is independent of the module-scoped
    spark fixture (which another test stops, ending the shared SparkContext).
    """
    test_spark = get_batch_spark(app_name="test-eta-job-11col-schema")
    try:
        shipments = [
            {
                "shipment_id": "S000050",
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
                "promised_date": "2026-12-01T09:00:00Z",
            }
        ]
        events = [
            {
                "shipment_id": "S000050",
                "status": "picked_up",
                "event_time": "2026-12-01T08:00:00Z",
                "ingest_time": "2026-12-01T08:00:05Z",
                "location": "Alexandria",
            },
        ]
        _write_jsonl(tmp_path / "bronze" / "batch" / "shipments.json", shipments)
        _write_jsonl(tmp_path / "bronze" / "stream" / "events" / "events_000001.json", events)

        run_eta_job(data_dir=tmp_path, spark=test_spark, status_mode="batch")

        cols = test_spark.read.format("delta").load(
            to_spark_uri(tmp_path / "silver" / "shipment_status")
        ).columns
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
        row = (
            test_spark.read.format("delta")
            .load(to_spark_uri(tmp_path / "silver" / "shipment_status"))
            .collect()[0]
        )
        # Role-2-owned columns populated by batch-mode status sync
        assert row["location"] == "Alexandria"
        assert row["last_event_id"] == "S000050:picked_up"
        # Role-3-owned columns populated by enrichment
        assert row["promised_date"] is not None
        assert row["ETA"] is not None
        assert row["at_risk"] is True
        assert row["delay_risk_score"] is not None
    finally:
        test_spark.stop()


def test_eta_job_automerge_adds_eta_columns_to_stream_created_table(tmp_path: Path):
    """stream_job creates table with 6 columns; eta_job autoMerge must add the
    5 Role-3 columns, yielding the full 11-column canonical schema.

    Creates its own SparkSession so it is independent of the module-scoped
    spark fixture (which another test stops, ending the shared SparkContext).
    """
    test_spark = get_batch_spark(app_name="test-eta-job-automerge")
    try:
        # Pre-seed a Delta table shaped exactly like stream_job's output (6 columns).
        status_df = test_spark.createDataFrame(
            [("S000060", "customs", "2026-12-01T10:30:00Z", "Port Said", "e1", "2026-12-01T10:30:05Z")],
            ["shipment_id", "status", "event_time", "location", "last_event_id", "ingest_time"],
        ).withColumn("event_time", F.to_timestamp("event_time")).withColumn(
            "ingest_time", F.to_timestamp("ingest_time")
        )
        status_df.write.format("delta").mode("overwrite").save(
            to_spark_uri(tmp_path / "silver" / "shipment_status")
        )

        shipments = [
            {
                "shipment_id": "S000060",
                "origin_port_id": "PSD",
                "origin": "Port Said",
                "origin_lat": 31.26,
                "origin_lon": 32.30,
                "destination": "Cairo",
                "dest_lat": 30.04,
                "dest_lon": 31.24,
                "carrier_id": "C1",
                "lane": "Port Said-Cairo",
                "pickup_time": "2026-12-01T08:00:00Z",
                "promised_date": "2026-12-01T09:00:00Z",
            }
        ]
        _write_jsonl(tmp_path / "bronze" / "batch" / "shipments.json", shipments)

        run_eta_job(data_dir=tmp_path, spark=test_spark, status_mode="batch")

        cols = test_spark.read.format("delta").load(
            to_spark_uri(tmp_path / "silver" / "shipment_status")
        ).columns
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
        row = (
            test_spark.read.format("delta")
            .load(to_spark_uri(tmp_path / "silver" / "shipment_status"))
            .collect()[0]
        )
        # Role-2-owned columns preserved by sync_status keep-newer guard
        assert row["location"] == "Port Said"
        assert row["last_event_id"] == "e1"
        assert row["status"] == "customs"
        # Role-3-owned columns added by autoMerge + enrichment
        assert row["promised_date"] is not None
        assert row["ETA"] is not None
        assert row["at_risk"] is True
        assert row["delay_risk_score"] is not None
    finally:
        test_spark.stop()
