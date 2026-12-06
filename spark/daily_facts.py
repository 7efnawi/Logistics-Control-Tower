"""Spark Batch job building Gold daily_shipment_facts and dimension Parquet tables."""
from __future__ import annotations

import argparse
from collections.abc import Iterator
from contextlib import contextmanager
from pathlib import Path
from typing import Any

from delta.tables import DeltaTable
from pyspark import SparkContext
from pyspark.sql import DataFrame, SparkSession, Window
from pyspark.sql import functions as F

from spark.batch_config import (
    BatchPaths,
    build_batch_paths,
    get_batch_spark,
    join_lakehouse_path,
    spark_has_json_files,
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

FACT_NOT_NULL_COLUMNS: tuple[str, ...] = (
    "shipment_id",
    "fact_date",
    "carrier_id",
    "origin_port_id",
    "is_delivered",
)
CARRIER_NOT_NULL_COLUMNS: tuple[str, ...] = ("carrier_id", "name")
PORT_NOT_NULL_COLUMNS: tuple[str, ...] = ("port_id", "name")

MILESTONE_STATUSES: tuple[tuple[str, str], ...] = (
    ("picked_up", "picked_up_at"),
    ("at_port", "at_port_at"),
    ("customs", "customs_at"),
    ("out_for_delivery", "out_for_delivery_at"),
    ("delivered", "delivered_at"),
)


def _read_json_checked(spark: SparkSession, path: Path | str, label: str) -> DataFrame:
    if not spark_path_exists(spark, path):
        raise FileNotFoundError(f"Missing {label} input file: {path}")
    return spark.read.json(to_spark_uri(path))


def _read_events_source(
    spark: SparkSession,
    paths: BatchPaths,
    allow_missing_events: bool = False,
) -> DataFrame | None:
    events_uri = to_spark_uri(paths.silver_shipment_events)
    if DeltaTable.isDeltaTable(spark, events_uri):
        df = spark.read.format("delta").load(events_uri)
    elif spark_has_json_files(spark, paths.bronze_events_dir):
        events_glob = join_lakehouse_path(paths.bronze_events_dir, "*.json")
        df = spark.read.json(to_spark_uri(events_glob))
    elif allow_missing_events:
        return None
    else:
        raise FileNotFoundError(
            f"Missing events source: neither {paths.silver_shipment_events} Delta "
            f"nor {paths.bronze_events_dir}/*.json found."
        )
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


def _validate_not_null(df: DataFrame, required_cols: tuple[str, ...], table_name: str) -> None:
    counts = df.agg(
        *[F.sum(F.when(F.col(col).isNull(), F.lit(1)).otherwise(F.lit(0))).alias(col) for col in required_cols]
    ).collect()[0]
    violations = {col: int(counts[col] or 0) for col in required_cols if (counts[col] or 0) > 0}
    if violations:
        raise ValueError(f"{table_name} contains NULLs in required NOT NULL columns: {violations}")


@contextmanager
def _utc_parquet_session_conf(session: SparkSession) -> Iterator[None]:
    prev_tz = session.conf.get("spark.sql.session.timeZone")
    prev_ts_type = session.conf.get("spark.sql.parquet.outputTimestampType")
    session.conf.set("spark.sql.session.timeZone", "UTC")
    session.conf.set("spark.sql.parquet.outputTimestampType", "TIMESTAMP_MICROS")
    try:
        yield
    finally:
        session.conf.set("spark.sql.session.timeZone", prev_tz)
        session.conf.set("spark.sql.parquet.outputTimestampType", prev_ts_type)


def run_daily_facts(
    data_dir: str | Path | None = None,
    spark: SparkSession | None = None,
    allow_missing_events: bool = False,
) -> dict[str, Any]:
    """Build and write Gold Parquet tables (daily_shipment_facts, dim_carriers, dim_ports)."""
    paths = build_batch_paths(data_dir=data_dir)
    owns_spark = (
        spark is None
        and SparkSession.getActiveSession() is None
        and SparkContext._active_spark_context is None
    )
    session = spark or get_batch_spark("lct-daily-facts")
    try:
        with _utc_parquet_session_conf(session):
            shipments_df = _read_json_checked(
                session, join_lakehouse_path(paths.bronze_batch_dir, "shipments.json"), "shipments"
            )
            carriers_df = _read_json_checked(
                session, join_lakehouse_path(paths.bronze_batch_dir, "carriers.json"), "carriers"
            )
            ports_df = _read_json_checked(
                session, join_lakehouse_path(paths.bronze_batch_dir, "ports.json"), "ports"
            )
            events_df = _read_events_source(session, paths, allow_missing_events=allow_missing_events)

            facts_df = build_daily_facts_df(shipments_df, events_df)
            dim_carriers_df = build_dim_carriers_df(carriers_df)
            dim_ports_df = build_dim_ports_df(ports_df)

            _validate_not_null(facts_df, FACT_NOT_NULL_COLUMNS, "daily_shipment_facts")
            _validate_not_null(dim_carriers_df, CARRIER_NOT_NULL_COLUMNS, "dim_carriers")
            _validate_not_null(dim_ports_df, PORT_NOT_NULL_COLUMNS, "dim_ports")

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
    parser.add_argument(
        "--allow-missing-events",
        action="store_true",
        help="Allow running even when neither silver/shipment_events nor bronze/stream/events exists",
    )
    args = parser.parse_args()
    summary = run_daily_facts(data_dir=args.data_dir, allow_missing_events=args.allow_missing_events)
    print(
        f"Daily facts Parquet complete -> {summary['facts_path']} | "
        f"facts={summary['facts_count']}, delivered={summary['delivered_count']}, "
        f"carriers={summary['carriers_count']}, ports={summary['ports_count']}"
    )


if __name__ == "__main__":
    main()
