"""Spark Batch job building Gold daily_shipment_facts and dimension Parquet tables."""
from __future__ import annotations

import argparse
from pathlib import Path
from typing import Any

from delta.tables import DeltaTable
from pyspark.sql import DataFrame, SparkSession, Window
from pyspark.sql import functions as F

from spark.batch_config import (
    BatchPaths,
    build_batch_paths,
    get_batch_spark,
    spark_path_exists,
    to_spark_uri,
)

EXPECTED_FACT_COLUMNS: tuple[str, ...] = (
    "shipment_id",
    "fact_date",
    "carrier_id",
    "origin_port_id",
    "origin",
    "destination",
    "lane",
    "pickup_time",
    "promised_date",
    "picked_up_at",
    "at_port_at",
    "customs_at",
    "out_for_delivery_at",
    "delivered_at",
    "current_status",
    "is_delivered",
)

MILESTONE_STATUSES: tuple[tuple[str, str], ...] = (
    ("picked_up", "picked_up_at"),
    ("at_port", "at_port_at"),
    ("customs", "customs_at"),
    ("out_for_delivery", "out_for_delivery_at"),
    ("delivered", "delivered_at"),
)


def _has_events_json(spark: SparkSession, events_dir: Path | str) -> bool:
    text = str(events_dir)
    if "://" in text or text.startswith("file:/"):
        if not spark_path_exists(spark, text):
            return False
        hconf = spark._jsc.hadoopConfiguration()
        hpath = spark._jvm.org.apache.hadoop.fs.Path(text)
        statuses = hpath.getFileSystem(hconf).listStatus(hpath)
        return any(str(st.getPath().getName()).endswith(".json") for st in statuses)
    local_dir = Path(events_dir)
    return local_dir.exists() and any(local_dir.glob("*.json"))


def _read_json_checked(spark: SparkSession, path: Path | str, label: str) -> DataFrame:
    if not spark_path_exists(spark, path):
        raise FileNotFoundError(f"Missing {label} input file: {path}")
    return spark.read.json(to_spark_uri(path))


def _read_events_source(spark: SparkSession, paths: BatchPaths) -> DataFrame | None:
    events_uri = to_spark_uri(paths.silver_shipment_events)
    if DeltaTable.isDeltaTable(spark, events_uri):
        df = spark.read.format("delta").load(events_uri)
    elif _has_events_json(spark, paths.bronze_events_dir):
        df = spark.read.json(to_spark_uri(paths.bronze_events_dir))
    else:
        return None
    return df.withColumn("event_time", F.to_timestamp("event_time")).withColumn(
        "ingest_time", F.to_timestamp("ingest_time")
    )


def build_daily_facts_df(shipments_df: DataFrame, events_df: DataFrame | None) -> DataFrame:
    """Transform shipments + events into the 16-column daily_shipment_facts DataFrame."""
    base = (
        shipments_df.select(
            F.col("shipment_id").cast("string").alias("shipment_id"),
            F.col("carrier_id").cast("string").alias("carrier_id"),
            F.col("origin_port_id").cast("string").alias("origin_port_id"),
            F.col("origin").cast("string").alias("origin"),
            F.col("destination").cast("string").alias("destination"),
            F.col("lane").cast("string").alias("lane"),
            F.to_timestamp("pickup_time").alias("pickup_time"),
            F.to_timestamp("promised_date").alias("promised_date"),
        )
        .dropDuplicates(["shipment_id"])
    )

    if events_df is not None:
        milestone_aggs = [
            F.min(F.when(F.col("status") == status_val, F.col("event_time"))).alias(col_name)
            for status_val, col_name in MILESTONE_STATUSES
        ]
        milestones = events_df.groupBy("shipment_id").agg(*milestone_aggs)

        latest_win = Window.partitionBy("shipment_id").orderBy(
            F.col("event_time").desc(),
            F.col("ingest_time").desc(),
            F.col("status").desc(),
        )
        latest = (
            events_df.withColumn("_rn", F.row_number().over(latest_win))
            .filter(F.col("_rn") == 1)
            .select(
                "shipment_id",
                F.col("status").cast("string").alias("_latest_status"),
                F.col("event_time").alias("_latest_event_time"),
            )
        )
        joined = base.join(milestones, on="shipment_id", how="left").join(
            latest, on="shipment_id", how="left"
        )
    else:
        joined = base.withColumn("_latest_status", F.lit(None).cast("string")).withColumn(
            "_latest_event_time", F.lit(None).cast("timestamp")
        )
        for _, col_name in MILESTONE_STATUSES:
            joined = joined.withColumn(col_name, F.lit(None).cast("timestamp"))

    facts = (
        joined.withColumn(
            "fact_date",
            F.to_date(F.coalesce(F.col("_latest_event_time"), F.col("pickup_time"))),
        )
        .withColumn(
            "current_status",
            F.coalesce(F.col("_latest_status"), F.lit("picked_up")).cast("string"),
        )
        .withColumn(
            "is_delivered",
            F.when(F.col("delivered_at").isNotNull(), F.lit(1)).otherwise(F.lit(0)).cast("int"),
        )
    )
    return facts.select(*EXPECTED_FACT_COLUMNS)


def build_dim_carriers_df(carriers_df: DataFrame) -> DataFrame:
    """Select exact Synapse/dbt contract columns for gold/dim_carriers."""
    return carriers_df.select(
        F.col("carrier_id").cast("string").alias("carrier_id"),
        F.col("name").cast("string").alias("name"),
    ).dropDuplicates(["carrier_id"])


def build_dim_ports_df(ports_df: DataFrame) -> DataFrame:
    """Select exact Synapse/dbt contract columns for gold/dim_ports."""
    return ports_df.select(
        F.col("port_id").cast("string").alias("port_id"),
        F.col("name").cast("string").alias("name"),
        F.col("country").cast("string").alias("country"),
        F.col("lat").cast("double").alias("lat"),
        F.col("lon").cast("double").alias("lon"),
    ).dropDuplicates(["port_id"])


def run_daily_facts(
    data_dir: str | Path | None = None,
    spark: SparkSession | None = None,
) -> dict[str, Any]:
    """Build and write Gold Parquet tables (daily_shipment_facts, dim_carriers, dim_ports)."""
    paths = build_batch_paths(data_dir=data_dir)
    owns_spark = spark is None
    session = spark or get_batch_spark("lct-daily-facts")
    try:
        shipments_df = _read_json_checked(session, paths.bronze_batch_dir / "shipments.json", "shipments")
        carriers_df = _read_json_checked(session, paths.bronze_batch_dir / "carriers.json", "carriers")
        ports_df = _read_json_checked(session, paths.bronze_batch_dir / "ports.json", "ports")
        events_df = _read_events_source(session, paths)

        facts_df = build_daily_facts_df(shipments_df, events_df)
        dim_carriers_df = build_dim_carriers_df(carriers_df)
        dim_ports_df = build_dim_ports_df(ports_df)

        facts_uri = to_spark_uri(paths.gold_daily_shipment_facts)
        carriers_uri = to_spark_uri(paths.gold_dim_carriers)
        ports_uri = to_spark_uri(paths.gold_dim_ports)

        facts_df.write.mode("overwrite").parquet(facts_uri)
        dim_carriers_df.write.mode("overwrite").parquet(carriers_uri)
        dim_ports_df.write.mode("overwrite").parquet(ports_uri)

        written_facts = session.read.parquet(facts_uri)
        facts_count = written_facts.count()
        delivered_count = written_facts.filter(F.col("is_delivered") == 1).count()
        carriers_count = session.read.parquet(carriers_uri).count()
        ports_count = session.read.parquet(ports_uri).count()

        return {
            "facts_count": facts_count,
            "delivered_count": delivered_count,
            "carriers_count": carriers_count,
            "ports_count": ports_count,
            "facts_path": facts_uri,
            "carriers_path": carriers_uri,
            "ports_path": ports_uri,
        }
    finally:
        if owns_spark:
            session.stop()


def main() -> None:
    parser = argparse.ArgumentParser(description="Role 3 Spark Batch Gold Daily Facts Parquet job")
    parser.add_argument(
        "--data-dir",
        default=None,
        help="Override Lakehouse data directory (default TOWER_DATA_DIR or ./data)",
    )
    args = parser.parse_args()
    summary = run_daily_facts(data_dir=args.data_dir)
    print(
        f"Daily facts Parquet complete -> {summary['facts_path']} | "
        f"facts={summary['facts_count']}, delivered={summary['delivered_count']}, "
        f"carriers={summary['carriers_count']}, ports={summary['ports_count']}"
    )


if __name__ == "__main__":
    main()
