"""Unit tests for spark.common (LakehousePaths, schemas, and Spark IO)."""
from pathlib import Path

import pytest

from spark.common import LakehousePaths, get_schemas


def test_lakehouse_paths_local(tmp_path: Path) -> None:
    paths = LakehousePaths(env="local", base_dir=tmp_path)
    assert paths.bronze_batch == str(tmp_path / "bronze" / "batch")
    assert paths.bronze_stream_events == str(tmp_path / "bronze" / "stream" / "events")
    assert paths.bronze_stream_gps == str(tmp_path / "bronze" / "stream" / "gps")
    assert paths.silver_shipment_events == str(tmp_path / "silver" / "shipment_events")
    assert paths.silver_shipment_status == str(tmp_path / "silver" / "shipment_status")
    assert paths.silver_last_ping == str(tmp_path / "silver" / "last_ping")
    assert paths.gold_daily_shipment_facts == str(tmp_path / "gold" / "daily_shipment_facts")
    assert paths.gold_dim_carriers == str(tmp_path / "gold" / "dim_carriers")
    assert paths.gold_dim_ports == str(tmp_path / "gold" / "dim_ports")


def test_lakehouse_paths_azure() -> None:
    paths = LakehousePaths(env="azure", storage_account="adlslogisticsdepi19")
    assert (
        paths.bronze_batch
        == "abfss://bronze@adlslogisticsdepi19.dfs.core.windows.net/batch"
    )
    assert (
        paths.silver_shipment_status
        == "abfss://silver@adlslogisticsdepi19.dfs.core.windows.net/shipment_status"
    )
    assert (
        paths.gold_daily_shipment_facts
        == "abfss://gold@adlslogisticsdepi19.dfs.core.windows.net/daily_shipment_facts"
    )
    assert (
        paths.gold_dim_carriers
        == "abfss://gold@adlslogisticsdepi19.dfs.core.windows.net/dim_carriers"
    )
    assert (
        paths.gold_dim_ports
        == "abfss://gold@adlslogisticsdepi19.dfs.core.windows.net/dim_ports"
    )


def test_lakehouse_paths_invalid_env() -> None:
    with pytest.raises(ValueError, match="Unsupported env"):
        LakehousePaths(env="prod")


def test_explicit_schemas_contract() -> None:
    pytest.importorskip("pyspark")
    schemas = get_schemas()

    assert set(schemas.keys()) == {
        "carriers",
        "ports",
        "shipments",
        "status_events",
        "gps_pings",
    }
    assert [f.name for f in schemas["carriers"].fields] == [
        "carrier_id",
        "name",
        "delay_factor",
        "speed_kmh",
    ]
    assert [f.name for f in schemas["ports"].fields] == [
        "port_id",
        "name",
        "country",
        "lat",
        "lon",
    ]
    assert [f.name for f in schemas["status_events"].fields] == [
        "event_id",
        "shipment_id",
        "status",
        "event_time",
        "ingest_time",
        "location",
    ]
