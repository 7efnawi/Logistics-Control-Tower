"""Shared SparkSession factory, explicit schemas, and local/ADLS Gen2 IO helpers.

Isolates storage prefixes (`data/` locally vs `abfss://` on Azure ADLS Gen2)
behind `LakehousePaths` so Role 3 batch & ETA logic stays environment-agnostic.
"""
from __future__ import annotations

import os
import sys
from dataclasses import dataclass
from pathlib import Path
from typing import TYPE_CHECKING

if TYPE_CHECKING:
    from pyspark.sql import DataFrame, SparkSession
    from pyspark.sql.types import StructType


@dataclass(frozen=True)
class LakehousePaths:
    """Resolve Bronze, Silver, and Gold paths for local disk or Azure ADLS Gen2."""

    env: str = "local"
    base_dir: str | Path = "data"
    storage_account: str = "adlslogisticsdepi19"

    def __post_init__(self) -> None:
        if self.env not in {"local", "azure"}:
            raise ValueError(f"Unsupported env {self.env!r}; expected 'local' or 'azure'.")

    def _uri(self, container: str, *parts: str) -> str:
        subpath = "/".join(p.strip("/") for p in parts if p)
        if self.env == "azure":
            prefix = f"abfss://{container}@{self.storage_account}.dfs.core.windows.net"
            return f"{prefix}/{subpath}" if subpath else prefix
        root = Path(self.base_dir) / container
        return str(root.joinpath(*parts) if parts else root)

    @property
    def bronze_batch(self) -> str:
        return self._uri("bronze", "batch")

    @property
    def bronze_stream_events(self) -> str:
        return self._uri("bronze", "stream", "events")

    @property
    def bronze_stream_gps(self) -> str:
        return self._uri("bronze", "stream", "gps")

    @property
    def silver_shipment_events(self) -> str:
        return self._uri("silver", "shipment_events")

    @property
    def silver_shipment_status(self) -> str:
        return self._uri("silver", "shipment_status")

    @property
    def silver_last_ping(self) -> str:
        return self._uri("silver", "last_ping")

    @property
    def gold_daily_shipment_facts(self) -> str:
        return self._uri("gold", "daily_shipment_facts")

    @property
    def gold_dim_carriers(self) -> str:
        return self._uri("gold", "dim_carriers")

    @property
    def gold_dim_ports(self) -> str:
        return self._uri("gold", "dim_ports")


def get_schemas() -> dict[str, "StructType"]:
    """Return explicit PySpark StructTypes matching simulator/generate.py & data_contract.md."""
    from pyspark.sql.types import DoubleType, StringType, StructField, StructType

    return {
        "carriers": StructType(
            [
                StructField("carrier_id", StringType(), False),
                StructField("name", StringType(), False),
                StructField("delay_factor", DoubleType(), True),
                StructField("speed_kmh", DoubleType(), True),
            ]
        ),
        "ports": StructType(
            [
                StructField("port_id", StringType(), False),
                StructField("name", StringType(), False),
                StructField("country", StringType(), True),
                StructField("lat", DoubleType(), True),
                StructField("lon", DoubleType(), True),
            ]
        ),
        "shipments": StructType(
            [
                StructField("shipment_id", StringType(), False),
                StructField("origin_port_id", StringType(), False),
                StructField("origin", StringType(), True),
                StructField("origin_lat", DoubleType(), True),
                StructField("origin_lon", DoubleType(), True),
                StructField("destination", StringType(), True),
                StructField("dest_lat", DoubleType(), True),
                StructField("dest_lon", DoubleType(), True),
                StructField("carrier_id", StringType(), False),
                StructField("lane", StringType(), True),
                StructField("pickup_time", StringType(), True),
                StructField("promised_date", StringType(), True),
            ]
        ),
        "status_events": StructType(
            [
                StructField("event_id", StringType(), True),
                StructField("shipment_id", StringType(), False),
                StructField("status", StringType(), False),
                StructField("event_time", StringType(), False),
                StructField("ingest_time", StringType(), True),
                StructField("location", StringType(), True),
            ]
        ),
        "gps_pings": StructType(
            [
                StructField("shipment_id", StringType(), False),
                StructField("lat", DoubleType(), False),
                StructField("lon", DoubleType(), False),
                StructField("speed_kmh", DoubleType(), True),
                StructField("ping_time", StringType(), False),
                StructField("ingest_time", StringType(), True),
            ]
        ),
    }


def build_spark_session(
    app_name: str = "lct-spark-batch",
    master: str | None = None,
) -> "SparkSession":
    """Create a SparkSession configured with Delta Lake extensions."""
    from delta import configure_spark_with_delta_lake
    from pyspark.sql import SparkSession

    os.environ.setdefault("PYSPARK_PYTHON", sys.executable)
    os.environ.setdefault("PYSPARK_DRIVER_PYTHON", sys.executable)

    builder = (
        SparkSession.builder.appName(app_name)
        .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
        .config(
            "spark.sql.catalog.spark_catalog",
            "org.apache.spark.sql.delta.catalog.DeltaCatalog",
        )
        .config("spark.sql.session.timeZone", "UTC")
    )
    if master:
        builder = builder.master(master)

    return configure_spark_with_delta_lake(builder).getOrCreate()


def read_jsonl(spark: "SparkSession", path: str, schema: "StructType") -> "DataFrame":
    """Read JSON Lines files with an explicit schema."""
    return spark.read.schema(schema).json(path)


def read_delta(spark: "SparkSession", path: str) -> "DataFrame":
    """Read a Delta Lake table from local path or ADLS Gen2."""
    return spark.read.format("delta").load(path)


def write_parquet(df: "DataFrame", path: str, mode: str = "overwrite") -> None:
    """Write a DataFrame as Parquet (required for Synapse Dedicated Pool COPY INTO)."""
    df.write.mode(mode).parquet(path)
