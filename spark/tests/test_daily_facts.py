import json
from datetime import date, datetime, timezone
from pathlib import Path

import duckdb
import pytest
from pyspark.sql import SparkSession
from pyspark.sql import functions as F

from spark.batch_config import get_batch_spark, to_spark_uri
from spark.daily_facts import EXPECTED_FACT_COLUMNS, run_daily_facts


@pytest.fixture(scope="module")
def spark():
    session = get_batch_spark(app_name="test-daily-facts", shuffle_partitions=2)
    yield session
    session.stop()


def _write_jsonl(path: Path, rows: list[dict]) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    with open(path, "w", encoding="utf-8") as fh:
        for row in rows:
            fh.write(json.dumps(row) + "\n")


def _seed_master(tmp_path: Path, shipments: list[dict]) -> None:
    _write_jsonl(
        tmp_path / "bronze" / "batch" / "carriers.json",
        [
            {"carrier_id": "C1", "name": "FastLine"},
            {"carrier_id": "C4", "name": "SlowWave"},
        ],
    )
    _write_jsonl(
        tmp_path / "bronze" / "batch" / "ports.json",
        [
            {"port_id": "ALX", "name": "Alexandria", "country": "EG", "lat": 31.20, "lon": 29.92},
        ],
    )
    _write_jsonl(tmp_path / "bronze" / "batch" / "shipments.json", shipments)


def test_daily_facts_16_columns_late_events_and_duckdb_parquet(spark, tmp_path: Path):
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
            "carrier_id": "C1",
            "lane": "Alexandria-Cairo",
            "pickup_time": "2026-12-01T08:00:00Z",
            "promised_date": "2026-12-05T08:00:00Z",
        },
        {
            "shipment_id": "S000002",
            "origin_port_id": "ALX",
            "origin": "Alexandria",
            "origin_lat": 31.20,
            "origin_lon": 29.92,
            "destination": "Giza",
            "dest_lat": 30.01,
            "dest_lon": 31.21,
            "carrier_id": "C4",
            "lane": "Alexandria-Giza",
            "pickup_time": "2026-12-02T09:00:00Z",
            "promised_date": "2026-12-06T09:00:00Z",
        },
        {
            # Zero-event shipment must still appear with fact_date=2026-12-03, is_delivered=0
            "shipment_id": "S000003",
            "origin_port_id": "ALX",
            "origin": "Alexandria",
            "origin_lat": 31.20,
            "origin_lon": 29.92,
            "destination": "Tanta",
            "dest_lat": 30.79,
            "dest_lon": 31.00,
            "carrier_id": "C1",
            "lane": "Alexandria-Tanta",
            "pickup_time": "2026-12-03T10:00:00Z",
            "promised_date": "2026-12-07T10:00:00Z",
        },
    ]
    events = [
        # S000001 complete lifecycle with duplicate picked_up (must pick min event_time)
        {"shipment_id": "S000001", "status": "picked_up", "event_time": "2026-12-01T08:00:00Z", "ingest_time": "2026-12-01T08:00:05Z"},
        {"shipment_id": "S000001", "status": "picked_up", "event_time": "2026-12-01T08:30:00Z", "ingest_time": "2026-12-01T08:30:05Z"},
        {"shipment_id": "S000001", "status": "at_port", "event_time": "2026-12-01T14:00:00Z", "ingest_time": "2026-12-01T14:00:05Z"},
        {"shipment_id": "S000001", "status": "customs", "event_time": "2026-12-02T06:00:00Z", "ingest_time": "2026-12-02T06:00:05Z"},
        {"shipment_id": "S000001", "status": "out_for_delivery", "event_time": "2026-12-02T18:00:00Z", "ingest_time": "2026-12-02T18:00:05Z"},
        {"shipment_id": "S000001", "status": "delivered", "event_time": "2026-12-03T11:00:00Z", "ingest_time": "2026-12-03T11:00:05Z"},
        # S000002 active shipment with late-arriving customs event (newer ingest_time, older event_time!)
        {"shipment_id": "S000002", "status": "picked_up", "event_time": "2026-12-02T09:00:00Z", "ingest_time": "2026-12-02T09:00:05Z"},
        {"shipment_id": "S000002", "status": "out_for_delivery", "event_time": "2026-12-04T15:00:00Z", "ingest_time": "2026-12-04T15:00:05Z"},
        {"shipment_id": "S000002", "status": "customs", "event_time": "2026-12-03T12:00:00Z", "ingest_time": "2026-12-05T20:00:00Z"},
    ]
    _seed_master(tmp_path, shipments)
    _write_jsonl(tmp_path / "bronze" / "stream" / "events" / "events_000001.json", events)

    summary = run_daily_facts(data_dir=tmp_path, spark=spark)
    assert summary["facts_count"] == 3
    assert summary["delivered_count"] == 1
    assert summary["carriers_count"] == 2
    assert summary["ports_count"] == 1

    facts_glob = (tmp_path / "gold" / "daily_shipment_facts" / "*.parquet").as_posix()
    carriers_glob = (tmp_path / "gold" / "dim_carriers" / "*.parquet").as_posix()
    ports_glob = (tmp_path / "gold" / "dim_ports" / "*.parquet").as_posix()

    con = duckdb.connect(":memory:")
    try:
        rel = con.sql(f"SELECT * FROM read_parquet('{facts_glob}')")
        assert tuple(rel.columns) == EXPECTED_FACT_COLUMNS

        rows = {
            r[0]: dict(zip(rel.columns, r))
            for r in con.execute(f"SELECT * FROM read_parquet('{facts_glob}') ORDER BY shipment_id").fetchall()
        }
        assert set(rows.keys()) == {"S000001", "S000002", "S000003"}

        s1 = rows["S000001"]
        assert s1["is_delivered"] == 1
        assert s1["current_status"] == "delivered"
        assert s1["fact_date"] == date(2026, 12, 3)
        assert isinstance(s1["picked_up_at"], datetime)
        assert s1["picked_up_at"].astimezone(timezone.utc) == datetime(2026, 12, 1, 8, 0, tzinfo=timezone.utc)

        s2 = rows["S000002"]
        assert s2["is_delivered"] == 0
        assert s2["delivered_at"] is None
        # Late-arriving customs (event_time 12-03, ingest_time 12-05) must NOT beat out_for_delivery (12-04)
        assert s2["current_status"] == "out_for_delivery"
        assert s2["customs_at"] is not None
        assert s2["fact_date"] == date(2026, 12, 4)

        s3 = rows["S000003"]
        assert s3["is_delivered"] == 0
        assert s3["current_status"] == "picked_up"
        assert s3["fact_date"] == date(2026, 12, 3)
        assert s3["picked_up_at"] is None
        assert s3["at_port_at"] is None
        assert s3["customs_at"] is None
        assert s3["out_for_delivery_at"] is None
        assert s3["delivered_at"] is None

        carriers = con.execute(f"SELECT carrier_id, name FROM read_parquet('{carriers_glob}') ORDER BY carrier_id").fetchall()
        assert carriers == [("C1", "FastLine"), ("C4", "SlowWave")]

        ports = con.execute(f"SELECT port_id, name, country, lat, lon FROM read_parquet('{ports_glob}')").fetchall()
        assert ports == [("ALX", "Alexandria", "EG", 31.20, 29.92)]
    finally:
        con.close()


def test_daily_facts_prefers_silver_delta_events_over_bronze(spark, tmp_path: Path):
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
            "pickup_time": "2026-12-01T08:00:00Z",
            "promised_date": "2026-12-05T08:00:00Z",
        }
    ]
    _seed_master(tmp_path, shipments)
    # Bronze only shows picked_up
    _write_jsonl(
        tmp_path / "bronze" / "stream" / "events" / "events_000001.json",
        [{"shipment_id": "S000010", "status": "picked_up", "event_time": "2026-12-01T08:00:00Z", "ingest_time": "2026-12-01T08:00:05Z"}],
    )
    # Silver Delta has delivered -> daily_facts must prefer Silver Delta
    silver_events = (
        spark.createDataFrame(
            [
                ("S000010", "picked_up", "2026-12-01T08:00:00Z", "2026-12-01T08:00:05Z"),
                ("S000010", "delivered", "2026-12-02T16:00:00Z", "2026-12-02T16:00:05Z"),
            ],
            ["shipment_id", "status", "event_time", "ingest_time"],
        )
        .withColumn("event_time", F.to_timestamp("event_time"))
        .withColumn("ingest_time", F.to_timestamp("ingest_time"))
    )
    silver_events.write.format("delta").mode("overwrite").save(to_spark_uri(tmp_path / "silver" / "shipment_events"))

    summary = run_daily_facts(data_dir=tmp_path, spark=spark)
    assert summary["facts_count"] == 1
    assert summary["delivered_count"] == 1

    facts_glob = (tmp_path / "gold" / "daily_shipment_facts" / "*.parquet").as_posix()
    con = duckdb.connect(":memory:")
    try:
        rel = con.sql(f"SELECT * FROM read_parquet('{facts_glob}')")
        row = dict(zip(rel.columns, con.execute(f"SELECT * FROM read_parquet('{facts_glob}')").fetchone()))
        assert row["current_status"] == "delivered"
        assert row["is_delivered"] == 1
        assert row["fact_date"] == date(2026, 12, 2)
        assert row["delivered_at"].astimezone(timezone.utc) == datetime(2026, 12, 2, 16, 0, tzinfo=timezone.utc)
    finally:
        con.close()


def test_run_daily_facts_raises_when_required_inputs_missing(spark, tmp_path: Path):
    # 1. Missing shipments.json
    with pytest.raises(FileNotFoundError, match="shipments"):
        run_daily_facts(data_dir=tmp_path, spark=spark)

    # 2. Missing carriers.json
    _write_jsonl(
        tmp_path / "bronze" / "batch" / "shipments.json",
        [{"shipment_id": "S1", "carrier_id": "C1", "origin_port_id": "ALX", "pickup_time": "2026-12-01T08:00:00Z"}],
    )
    with pytest.raises(FileNotFoundError, match="carriers"):
        run_daily_facts(data_dir=tmp_path, spark=spark)

    # 3. Missing ports.json
    _write_jsonl(tmp_path / "bronze" / "batch" / "carriers.json", [{"carrier_id": "C1", "name": "FastLine"}])
    with pytest.raises(FileNotFoundError, match="ports"):
        run_daily_facts(data_dir=tmp_path, spark=spark)

    # 4. Missing event sources (neither silver Delta nor bronze JSON)
    _write_jsonl(tmp_path / "bronze" / "batch" / "ports.json", [{"port_id": "ALX", "name": "Alexandria"}])
    with pytest.raises(FileNotFoundError, match="events"):
        run_daily_facts(data_dir=tmp_path, spark=spark)


def test_run_daily_facts_uses_utc_for_fact_date_and_restores_caller_conf(spark, tmp_path: Path):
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
            "carrier_id": "C1",
            "lane": "Alexandria-Cairo",
            "pickup_time": "2026-12-03T01:00:00Z",
            "promised_date": "2026-12-07T01:00:00Z",
        }
    ]
    events = [
        {
            "shipment_id": "S000030",
            "status": "picked_up",
            "event_time": "2026-12-03T01:00:00Z",  # In LA this would be 2026-12-02 17:00
            "ingest_time": "2026-12-03T01:00:05Z",
        }
    ]
    _seed_master(tmp_path, shipments)
    _write_jsonl(tmp_path / "bronze" / "stream" / "events" / "events_000001.json", events)

    prev_tz = spark.conf.get("spark.sql.session.timeZone")
    spark.conf.set("spark.sql.session.timeZone", "America/Los_Angeles")
    try:
        run_daily_facts(data_dir=tmp_path, spark=spark)
        assert spark.conf.get("spark.sql.session.timeZone") == "America/Los_Angeles"
    finally:
        spark.conf.set("spark.sql.session.timeZone", prev_tz)

    facts_glob = (tmp_path / "gold" / "daily_shipment_facts" / "*.parquet").as_posix()
    con = duckdb.connect(":memory:")
    try:
        fact_date_val = con.execute(f"SELECT fact_date FROM read_parquet('{facts_glob}')").fetchone()[0]
        assert fact_date_val == date(2026, 12, 3)
    finally:
        con.close()


def test_run_daily_facts_rejects_null_required_columns(spark, tmp_path: Path):
    shipments = [
        {
            "shipment_id": "S000040",
            "origin_port_id": "ALX",
            "origin": "Alexandria",
            "destination": "Cairo",
            "carrier_id": None,  # NOT NULL violation!
            "lane": "Alexandria-Cairo",
            "pickup_time": "2026-12-01T08:00:00Z",
            "promised_date": "2026-12-05T08:00:00Z",
        }
    ]
    _seed_master(tmp_path, shipments)
    with pytest.raises(ValueError, match="carrier_id"):
        run_daily_facts(data_dir=tmp_path, spark=spark, allow_missing_events=True)


def test_run_daily_facts_does_not_stop_active_caller_session(spark, tmp_path: Path):
    shipments = [
        {
            "shipment_id": "S000050",
            "origin_port_id": "ALX",
            "origin": "Alexandria",
            "destination": "Cairo",
            "carrier_id": "C1",
            "lane": "Alexandria-Cairo",
            "pickup_time": "2026-12-01T08:00:00Z",
            "promised_date": "2026-12-05T08:00:00Z",
        }
    ]
    _seed_master(tmp_path, shipments)
    summary = run_daily_facts(data_dir=tmp_path, allow_missing_events=True)
    assert summary["facts_count"] == 1
    assert SparkSession.getActiveSession() is not None
    assert spark.range(1).count() == 1


def test_run_daily_facts_preserves_prior_gold_when_later_write_fails(spark, tmp_path: Path, monkeypatch):
    shipments_v1 = [
        {
            "shipment_id": "S_V1",
            "origin_port_id": "ALX",
            "origin": "Alexandria",
            "destination": "Cairo",
            "carrier_id": "C1",
            "lane": "Alexandria-Cairo",
            "pickup_time": "2026-12-01T08:00:00Z",
            "promised_date": "2026-12-05T08:00:00Z",
        }
    ]
    _seed_master(tmp_path, shipments_v1)
    first = run_daily_facts(data_dir=tmp_path, spark=spark, allow_missing_events=True)
    assert first["run_id"]

    # Now attempt a v2 run whose third staged write (dim_ports) fails mid-bundle
    shipments_v2 = [
        {
            "shipment_id": "S_V2",
            "origin_port_id": "ALX",
            "origin": "Alexandria",
            "destination": "Cairo",
            "carrier_id": "C1",
            "lane": "Alexandria-Cairo",
            "pickup_time": "2026-12-02T08:00:00Z",
            "promised_date": "2026-12-06T08:00:00Z",
        }
    ]
    _seed_master(tmp_path, shipments_v2)

    from pyspark.sql import DataFrameWriter

    orig_parquet = DataFrameWriter.parquet

    def _fail_on_ports(self, path, *args, **kwargs):
        if "dim_ports" in str(path):
            raise RuntimeError("Simulated ADLS transient write failure")
        return orig_parquet(self, path, *args, **kwargs)

    monkeypatch.setattr(DataFrameWriter, "parquet", _fail_on_ports)
    with pytest.raises(RuntimeError, match="Simulated ADLS transient write failure"):
        run_daily_facts(data_dir=tmp_path, spark=spark, allow_missing_events=True)

    # Prior v1 Gold export must remain completely intact and staging dirs cleaned up
    facts_glob = (tmp_path / "gold" / "daily_shipment_facts" / "*.parquet").as_posix()
    con = duckdb.connect(":memory:")
    try:
        ids = [r[0] for r in con.execute(f"SELECT shipment_id FROM read_parquet('{facts_glob}')").fetchall()]
        assert ids == ["S_V1"]
    finally:
        con.close()
    assert not list((tmp_path / "gold").glob("*._staging_*"))


def test_run_daily_facts_cold_start_without_active_spark(spark, tmp_path: Path):
    spark.stop()
    assert SparkSession.getActiveSession() is None

    shipments = [
        {
            "shipment_id": "S000099",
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
            "promised_date": "2026-12-05T08:00:00Z",
        }
    ]
    _seed_master(tmp_path, shipments)
    summary = run_daily_facts(data_dir=tmp_path, allow_missing_events=True)
    assert summary["facts_count"] == 1
    assert summary["delivered_count"] == 0
    assert SparkSession.getActiveSession() is None
