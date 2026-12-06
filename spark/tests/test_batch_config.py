from pathlib import Path
import sys

import pytest

from spark.batch_config import (
    DEFAULT_SPEED_KMH,
    EARTH_RADIUS_KM,
    build_batch_paths,
    configure_windows_spark_env,
    join_lakehouse_path,
    spark_path_exists,
    to_spark_uri,
)


def test_build_batch_paths_uses_override_dir(tmp_path: Path):
    paths = build_batch_paths(data_dir=tmp_path)
    assert paths.data_dir == tmp_path
    assert paths.bronze_batch_dir == tmp_path / "bronze" / "batch"
    assert paths.bronze_events_dir == tmp_path / "bronze" / "stream" / "events"
    assert paths.bronze_gps_dir == tmp_path / "bronze" / "stream" / "gps"
    assert paths.silver_shipment_events == tmp_path / "silver" / "shipment_events"
    assert paths.silver_shipment_status == tmp_path / "silver" / "shipment_status"
    assert paths.silver_last_ping == tmp_path / "silver" / "last_ping"
    assert paths.gold_daily_shipment_facts == tmp_path / "gold" / "daily_shipment_facts"
    assert paths.gold_dim_carriers == tmp_path / "gold" / "dim_carriers"
    assert paths.gold_dim_ports == tmp_path / "gold" / "dim_ports"


def test_build_batch_paths_reads_tower_data_dir_env(monkeypatch, tmp_path: Path):
    monkeypatch.setenv("TOWER_DATA_DIR", str(tmp_path))
    paths = build_batch_paths()
    assert paths.data_dir == tmp_path
    assert paths.gold_daily_shipment_facts == tmp_path / "gold" / "daily_shipment_facts"


def test_constants_match_contract():
    assert EARTH_RADIUS_KM == 6371.0
    assert DEFAULT_SPEED_KMH == 50.0


def test_configure_windows_spark_env_sets_python_and_locale(monkeypatch):
    monkeypatch.delenv("PYSPARK_PYTHON", raising=False)
    monkeypatch.delenv("PYSPARK_DRIVER_PYTHON", raising=False)
    applied = configure_windows_spark_env(python_executable=sys.executable)
    assert applied["PYSPARK_PYTHON"] == sys.executable
    assert applied["PYSPARK_DRIVER_PYTHON"] == sys.executable
    assert "-Duser.language=en" in applied["SPARK_JAVA_LOCALE_OPTS"]
    assert "-Duser.country=US" in applied["SPARK_JAVA_LOCALE_OPTS"]


def test_build_batch_paths_ignores_empty_tower_data_dir(monkeypatch):
    monkeypatch.setenv("TOWER_DATA_DIR", "")
    paths = build_batch_paths()
    assert paths.data_dir == paths.root / "data"


def test_to_spark_uri_preserves_abfss_and_converts_local(tmp_path: Path):
    abfss = "abfss://silver@adlslogisticsdepi19.dfs.core.windows.net/shipment_status"
    assert to_spark_uri(abfss) == abfss
    local_uri = to_spark_uri(tmp_path / "dir with spaces" / "delta_tbl")
    assert "\\" not in local_uri
    assert "%20" not in local_uri
    assert local_uri.endswith("dir with spaces/delta_tbl")


def test_spark_path_exists_local_file_and_missing(tmp_path: Path):
    existing = tmp_path / "carriers.json"
    existing.write_text('{"carrier_id":"C1","name":"FastLine"}\n', encoding="utf-8")
    assert spark_path_exists(None, existing) is True
    assert spark_path_exists(None, tmp_path / "missing.json") is False


def test_build_batch_paths_preserves_abfss_uri(monkeypatch):
    uri_root = "abfss://lake@adlslogisticsdepi19.dfs.core.windows.net/root/"
    paths = build_batch_paths(data_dir=uri_root)
    assert paths.data_dir == "abfss://lake@adlslogisticsdepi19.dfs.core.windows.net/root"
    assert paths.bronze_batch_dir == "abfss://lake@adlslogisticsdepi19.dfs.core.windows.net/root/bronze/batch"
    assert paths.bronze_events_dir == "abfss://lake@adlslogisticsdepi19.dfs.core.windows.net/root/bronze/stream/events"
    assert paths.silver_shipment_events == "abfss://lake@adlslogisticsdepi19.dfs.core.windows.net/root/silver/shipment_events"
    assert paths.gold_daily_shipment_facts == "abfss://lake@adlslogisticsdepi19.dfs.core.windows.net/root/gold/daily_shipment_facts"
    assert to_spark_uri(paths.gold_daily_shipment_facts) == (
        "abfss://lake@adlslogisticsdepi19.dfs.core.windows.net/root/gold/daily_shipment_facts"
    )
    assert join_lakehouse_path(paths.bronze_batch_dir, "shipments.json") == (
        "abfss://lake@adlslogisticsdepi19.dfs.core.windows.net/root/bronze/batch/shipments.json"
    )

    monkeypatch.setenv("TOWER_DATA_DIR", uri_root)
    env_paths = build_batch_paths()
    assert env_paths.gold_dim_carriers == "abfss://lake@adlslogisticsdepi19.dfs.core.windows.net/root/gold/dim_carriers"


def test_spark_path_exists_remote_uri_requires_spark_and_uses_hadoop_fs():
    remote = "abfss://lake@adlslogisticsdepi19.dfs.core.windows.net/root/bronze/batch/shipments.json"
    with pytest.raises(ValueError, match="SparkSession is required"):
        spark_path_exists(None, remote)

    class _FakeFS:
        def exists(self, hpath):
            return hpath.endswith("shipments.json")

    class _FakePath:
        def __new__(cls, text):
            return text

    class _FakeStr(str):
        def getFileSystem(self, _conf):
            return _FakeFS()

    class _FakeHdfsPath:
        def __call__(self, text):
            return _FakeStr(text)

    class _FakeHadoop:
        Path = _FakeHdfsPath()

    class _FakeFsPkg:
        hadoop = type("H", (), {"fs": _FakeHadoop()})()

    class _FakeOrg:
        apache = _FakeFsPkg()

    class _FakeJvm:
        org = _FakeOrg()

    class _FakeJsc:
        def hadoopConfiguration(self):
            return {}

    fake_spark = type("FakeSpark", (), {"_jvm": _FakeJvm(), "_jsc": _FakeJsc()})()
    assert spark_path_exists(fake_spark, remote) is True
    assert spark_path_exists(fake_spark, "abfss://lake@acct/missing.json") is False
