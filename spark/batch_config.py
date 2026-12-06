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
    data_dir: Path
    bronze_dir: Path
    bronze_batch_dir: Path
    bronze_events_dir: Path
    bronze_gps_dir: Path
    silver_dir: Path
    silver_shipment_events: Path
    silver_shipment_status: Path
    silver_last_ping: Path
    gold_dir: Path
    gold_daily_shipment_facts: Path
    gold_dim_carriers: Path
    gold_dim_ports: Path


def build_batch_paths(
    data_dir: str | Path | None = None,
    root: str | Path | None = None,
) -> BatchPaths:
    """Resolve Bronze, Silver, and Gold paths from override, TOWER_DATA_DIR, or repo root."""
    resolved_root = Path(root) if root is not None else Path(__file__).resolve().parents[1]
    if data_dir is not None:
        resolved_data = Path(data_dir)
    else:
        resolved_data = Path(os.environ.get("TOWER_DATA_DIR") or (resolved_root / "data"))

    bronze = resolved_data / "bronze"
    silver = resolved_data / "silver"
    gold = resolved_data / "gold"

    return BatchPaths(
        root=resolved_root,
        data_dir=resolved_data,
        bronze_dir=bronze,
        bronze_batch_dir=bronze / "batch",
        bronze_events_dir=bronze / "stream" / "events",
        bronze_gps_dir=bronze / "stream" / "gps",
        silver_dir=silver,
        silver_shipment_events=silver / "shipment_events",
        silver_shipment_status=silver / "shipment_status",
        silver_last_ping=silver / "last_ping",
        gold_dir=gold,
        gold_daily_shipment_facts=gold / "daily_shipment_facts",
        gold_dim_carriers=gold / "dim_carriers",
        gold_dim_ports=gold / "dim_ports",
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
    if "://" in text or text.startswith("file:/"):
        return text
    return Path(path).resolve().as_posix()


def spark_path_exists(spark: "SparkSession | None", path: Path | str) -> bool:
    """Check existence for local paths and Hadoop/ADLS URIs (e.g. abfss://)."""
    text = str(path)
    if "://" in text or text.startswith("file:/"):
        if spark is None:
            raise ValueError(f"SparkSession is required to check remote URI: {text}")
        jvm = spark._jvm
        hconf = spark._jsc.hadoopConfiguration()
        hpath = jvm.org.apache.hadoop.fs.Path(text)
        return bool(hpath.getFileSystem(hconf).exists(hpath))
    return Path(path).exists()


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
