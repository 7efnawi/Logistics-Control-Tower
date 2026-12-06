"""Centralized path resolution and local Windows Spark environment helpers for Role 3."""
from __future__ import annotations

import os
import sys
from dataclasses import dataclass
from pathlib import Path
from typing import TYPE_CHECKING

if TYPE_CHECKING:
    from pyspark.sql import SparkSession

EARTH_RADIUS_KM: float = 6371.0
DEFAULT_SPEED_KMH: float = 50.0
SPARK_JAVA_LOCALE_OPTS: str = "-Duser.language=en -Duser.country=US"


@dataclass(frozen=True)
class BatchPaths:
    """Immutable Lakehouse paths shared by Spark Batch jobs and tests."""

    root: Path
    data_dir: Path | str
    bronze_dir: Path | str
    bronze_batch_dir: Path | str
    bronze_events_dir: Path | str
    bronze_gps_dir: Path | str
    silver_dir: Path | str
    silver_shipment_events: Path | str
    silver_shipment_status: Path | str
    silver_last_ping: Path | str
    gold_dir: Path | str
    gold_daily_shipment_facts: Path | str
    gold_dim_carriers: Path | str
    gold_dim_ports: Path | str


def is_remote_uri(path: Path | str) -> bool:
    """Return True if path is a scheme-prefixed URI (e.g. abfss://, wasbs://, file:/)."""
    text = str(path)
    return "://" in text or text.startswith("file:/")


def join_lakehouse_path(base: Path | str, *parts: str) -> Path | str:
    """Join path segments using '/' for remote URIs and pathlib.Path for local paths."""
    if isinstance(base, str) and is_remote_uri(base):
        cleaned = [p.strip("/") for p in parts if p and p.strip("/")]
        return "/".join([base.rstrip("/"), *cleaned])
    return Path(base).joinpath(*parts)


def build_batch_paths(
    data_dir: str | Path | None = None,
    root: str | Path | None = None,
) -> BatchPaths:
    """Resolve Bronze, Silver, and Gold paths from override, TOWER_DATA_DIR, or repo root."""
    resolved_root = Path(root) if root is not None else Path(__file__).resolve().parents[1]
    raw_data: Path | str = (
        data_dir if data_dir is not None else (os.environ.get("TOWER_DATA_DIR") or (resolved_root / "data"))
    )
    if isinstance(raw_data, str) and is_remote_uri(raw_data):
        resolved_data: Path | str = raw_data.rstrip("/")
    else:
        resolved_data = Path(raw_data)

    bronze = join_lakehouse_path(resolved_data, "bronze")
    silver = join_lakehouse_path(resolved_data, "silver")
    gold = join_lakehouse_path(resolved_data, "gold")

    return BatchPaths(
        root=resolved_root,
        data_dir=resolved_data,
        bronze_dir=bronze,
        bronze_batch_dir=join_lakehouse_path(bronze, "batch"),
        bronze_events_dir=join_lakehouse_path(bronze, "stream", "events"),
        bronze_gps_dir=join_lakehouse_path(bronze, "stream", "gps"),
        silver_dir=silver,
        silver_shipment_events=join_lakehouse_path(silver, "shipment_events"),
        silver_shipment_status=join_lakehouse_path(silver, "shipment_status"),
        silver_last_ping=join_lakehouse_path(silver, "last_ping"),
        gold_dir=gold,
        gold_daily_shipment_facts=join_lakehouse_path(gold, "daily_shipment_facts"),
        gold_dim_carriers=join_lakehouse_path(gold, "dim_carriers"),
        gold_dim_ports=join_lakehouse_path(gold, "dim_ports"),
    )


def _find_windows_jdk17() -> Path | None:
    """Locate a side-by-side JDK 17 installation on Windows if JAVA_HOME is missing or Java 21."""
    candidates = [
        Path.home() / ".jdks",
        Path("C:/Program Files/Eclipse Adoptium"),
        Path("C:/Program Files/Java"),
    ]
    for base in candidates:
        if not base.exists():
            continue
        for entry in sorted(base.iterdir()):
            if entry.is_dir() and "17" in entry.name and (entry / "bin" / "java.exe").exists():
                return entry
    return None


def configure_windows_spark_env(python_executable: str | None = None) -> dict[str, str]:
    """Ensure PySpark worker Python, JDK 17, HADOOP_HOME, and ASCII locale are configured."""
    py_exe = python_executable or sys.executable
    os.environ["PYSPARK_PYTHON"] = py_exe
    os.environ["PYSPARK_DRIVER_PYTHON"] = py_exe

    if os.name == "nt":
        cur_java = os.environ.get("JAVA_HOME", "")
        if not cur_java or "21" in Path(cur_java).name:
            jdk17 = _find_windows_jdk17()
            if jdk17 is not None:
                os.environ["JAVA_HOME"] = str(jdk17)

        if not os.environ.get("HADOOP_HOME") and Path("C:/hadoop/bin/winutils.exe").exists():
            os.environ["HADOOP_HOME"] = "C:\\hadoop"

    return {
        "PYSPARK_PYTHON": os.environ["PYSPARK_PYTHON"],
        "PYSPARK_DRIVER_PYTHON": os.environ["PYSPARK_DRIVER_PYTHON"],
        "JAVA_HOME": os.environ.get("JAVA_HOME", ""),
        "HADOOP_HOME": os.environ.get("HADOOP_HOME", ""),
        "SPARK_JAVA_LOCALE_OPTS": SPARK_JAVA_LOCALE_OPTS,
    }


def to_spark_uri(path: Path | str) -> str:
    """Convert a local path to a Spark-safe POSIX path while leaving remote URIs intact."""
    text = str(path)
    if is_remote_uri(text):
        return text
    return Path(path).resolve().as_posix()


def spark_path_exists(spark: "SparkSession | None", path: Path | str) -> bool:
    """Check existence for local paths and Hadoop/ADLS URIs (e.g. abfss://)."""
    text = str(path)
    if is_remote_uri(text):
        if spark is None:
            raise ValueError(f"SparkSession is required to check remote URI: {text}")
        jvm = spark._jvm
        hconf = spark._jsc.hadoopConfiguration()
        hpath = jvm.org.apache.hadoop.fs.Path(text)
        return bool(hpath.getFileSystem(hconf).exists(hpath))
    return Path(path).exists()


def spark_has_json_files(spark: "SparkSession | None", directory: Path | str) -> bool:
    """Return True if a local or Hadoop/ADLS directory contains at least one .json file."""
    if is_remote_uri(directory):
        if not spark_path_exists(spark, directory):
            return False
        assert spark is not None
        hconf = spark._jsc.hadoopConfiguration()
        hpath = spark._jvm.org.apache.hadoop.fs.Path(str(directory))
        statuses = hpath.getFileSystem(hconf).listStatus(hpath)
        return any(str(st.getPath().getName()).endswith(".json") for st in statuses)
    local_dir = Path(directory)
    return local_dir.exists() and any(local_dir.glob("*.json"))


def has_active_spark() -> bool:
    """Return True if a SparkSession or SparkContext is already active in this process."""
    from pyspark import SparkContext
    from pyspark.sql import SparkSession

    return SparkSession.getActiveSession() is not None or SparkContext._active_spark_context is not None


def get_batch_spark(app_name: str = "tower-batch", shuffle_partitions: int = 4) -> "SparkSession":
    """Create a Delta-enabled SparkSession with UTC timezone, TIMESTAMP_MICROS Parquet, and ASCII JVM locale."""
    from delta import configure_spark_with_delta_pip
    from pyspark.sql import SparkSession

    env = configure_windows_spark_env()
    locale_opts = env["SPARK_JAVA_LOCALE_OPTS"]
    builder = (
        SparkSession.builder.appName(app_name)
        .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
        .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog")
        .config("spark.databricks.delta.schema.autoMerge.enabled", "true")
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.sql.parquet.outputTimestampType", "TIMESTAMP_MICROS")
        .config("spark.sql.shuffle.partitions", str(shuffle_partitions))
        .config("spark.driver.extraJavaOptions", locale_opts)
        .config("spark.executor.extraJavaOptions", locale_opts)
    )
    spark = configure_spark_with_delta_pip(builder).getOrCreate()
    spark.sparkContext.setLogLevel("WARN")
    return spark
