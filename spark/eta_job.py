"""Spark Batch job for carrier-lane speed estimation and live ETA / at_risk enrichment."""
from __future__ import annotations

import argparse
from datetime import datetime
from pathlib import Path
from typing import Any, Literal

from delta.tables import DeltaTable
from pyspark.sql import DataFrame, SparkSession, Window
from pyspark.sql import functions as F
from pyspark.sql import types as T

from spark import config
from spark.batch_config import (
    DEFAULT_SPEED_KMH,
    EARTH_RADIUS_KM,
    BatchPaths,
    build_batch_paths,
    get_batch_spark,
    has_active_spark,
    join_lakehouse_path,
    spark_has_json_files,
    spark_path_exists,
    to_spark_uri,
)
from spark.eta_math import SpeedLookup, estimate_carrier_lane_speeds, haversine_km, parse_utc_timestamp

# Canonical 11-column silver/shipment_status schema shared with stream_job.
STATUS_SCHEMA = config.STATUS_SCHEMA


def _read_shipments(spark: SparkSession, paths: BatchPaths) -> DataFrame:
    shipments_file = join_lakehouse_path(paths.bronze_batch_dir, "shipments.json")
    if not spark_path_exists(spark, shipments_file):
        raise FileNotFoundError(f"Missing shipments master file: {shipments_file}")
    return (
        spark.read.json(to_spark_uri(shipments_file))
        .withColumn("pickup_time", F.to_timestamp("pickup_time"))
        .withColumn("promised_date", F.to_timestamp("promised_date"))
        .withColumn("origin_lat", F.col("origin_lat").cast("double"))
        .withColumn("origin_lon", F.col("origin_lon").cast("double"))
        .withColumn("dest_lat", F.col("dest_lat").cast("double"))
        .withColumn("dest_lon", F.col("dest_lon").cast("double"))
    )


def _read_events(spark: SparkSession, paths: BatchPaths) -> DataFrame | None:
    events_uri = to_spark_uri(paths.silver_shipment_events)
    if DeltaTable.isDeltaTable(spark, events_uri):
        df = spark.read.format("delta").load(events_uri)
    elif spark_has_json_files(spark, paths.bronze_events_dir):
        df = spark.read.json(to_spark_uri(join_lakehouse_path(paths.bronze_events_dir, "*.json")))
    else:
        return None
    return df.withColumn("event_time", F.to_timestamp("event_time")).withColumn(
        "ingest_time", F.to_timestamp("ingest_time")
    )


def _read_status(
    spark: SparkSession,
    paths: BatchPaths,
    events_df: DataFrame | None,
    status_mode: Literal["streaming", "batch"] = "streaming",
) -> DataFrame:
    if status_mode not in ("streaming", "batch"):
        raise ValueError(f"Invalid status_mode {status_mode!r}; expected 'streaming' or 'batch'.")
    status_uri = to_spark_uri(paths.silver_shipment_status)
    has_delta_status = DeltaTable.isDeltaTable(spark, status_uri)

    if status_mode == "streaming" and has_delta_status:
        return (
            spark.read.format("delta")
            .load(status_uri)
            .withColumn("event_time", F.to_timestamp("event_time"))
            .withColumn("ingest_time", F.to_timestamp("ingest_time"))
        )
    if events_df is not None:
        win = Window.partitionBy("shipment_id").orderBy(F.col("event_time").desc(), F.col("ingest_time").desc())
        latest = events_df.withColumn("_rn", F.row_number().over(win)).filter(F.col("_rn") == 1)
        cols = ["shipment_id", "status", "event_time", "ingest_time"]
        cols.append("location" if "location" in events_df.columns else F.lit(None).cast("string").alias("location"))
        if "last_event_id" in events_df.columns:
            cols.append("last_event_id")
        elif "event_id" in events_df.columns:
            cols.append(F.col("event_id").alias("last_event_id"))
        else:
            cols.append(F.concat_ws(":", F.col("shipment_id"), F.col("status")).alias("last_event_id"))
        return latest.select(*cols)
    if has_delta_status:
        return (
            spark.read.format("delta")
            .load(status_uri)
            .withColumn("event_time", F.to_timestamp("event_time"))
            .withColumn("ingest_time", F.to_timestamp("ingest_time"))
        )
    raise FileNotFoundError(
        f"Neither {paths.silver_shipment_status} Delta nor {paths.bronze_events_dir} JSON found."
    )


def _read_gps_all(spark: SparkSession, paths: BatchPaths) -> DataFrame | None:
    if not spark_has_json_files(spark, paths.bronze_gps_dir):
        return None
    return (
        spark.read.json(to_spark_uri(join_lakehouse_path(paths.bronze_gps_dir, "*.json")))
        .withColumn("ping_time", F.to_timestamp("ping_time"))
        .withColumn("ingest_time", F.to_timestamp("ingest_time"))
        .withColumn("lat", F.col("lat").cast("double"))
        .withColumn("lon", F.col("lon").cast("double"))
        .withColumn("speed_kmh", F.col("speed_kmh").cast("double"))
    )


def _read_last_ping(spark: SparkSession, paths: BatchPaths, gps_df: DataFrame | None) -> DataFrame | None:
    ping_uri = to_spark_uri(paths.silver_last_ping)
    if DeltaTable.isDeltaTable(spark, ping_uri):
        return (
            spark.read.format("delta")
            .load(ping_uri)
            .withColumn("ping_time", F.to_timestamp("ping_time"))
            .withColumn("lat", F.col("lat").cast("double"))
            .withColumn("lon", F.col("lon").cast("double"))
            .withColumn("speed_kmh", F.col("speed_kmh").cast("double"))
        )
    if gps_df is None:
        return None
    win = Window.partitionBy("shipment_id").orderBy(F.col("ping_time").desc(), F.col("ingest_time").desc())
    return (
        gps_df.withColumn("_rn", F.row_number().over(win))
        .filter(F.col("_rn") == 1)
        .select("shipment_id", "lat", "lon", "speed_kmh", "ping_time")
    )


def compute_carrier_lane_speeds(
    shipments_df: DataFrame,
    events_df: DataFrame | None = None,
    gps_df: DataFrame | None = None,
    status_df: DataFrame | None = None,
    default_speed_kmh: float = DEFAULT_SPEED_KMH,
) -> SpeedLookup:
    """Estimate 3-tier (carrier_id, lane) -> carrier_id -> default speeds from delivered trips."""
    delivered_ids: DataFrame | None = None
    milestones_df: DataFrame | None = None

    if events_df is not None:
        delivered_ids = (
            events_df.filter(F.col("status") == "delivered")
            .select("shipment_id")
            .distinct()
        )
        milestones_df = events_df.groupBy("shipment_id").agg(
            F.min(F.when(F.col("status") == "picked_up", F.col("event_time"))).alias("picked_up_at"),
            F.min(F.when(F.col("status") == "delivered", F.col("event_time"))).alias("delivered_at"),
        )
    elif status_df is not None:
        delivered_ids = (
            status_df.filter(F.col("status") == "delivered")
            .select("shipment_id")
            .distinct()
        )

    if delivered_ids is None:
        return estimate_carrier_lane_speeds([], default_speed_kmh=default_speed_kmh)

    completed = shipments_df.join(delivered_ids, on="shipment_id", how="inner")

    if gps_df is not None:
        moving_gps = (
            gps_df.filter(F.col("speed_kmh") > 0.0)
            .groupBy("shipment_id")
            .agg(F.avg("speed_kmh").alias("gps_speed_kmh"))
        )
        completed = completed.join(moving_gps, on="shipment_id", how="left")
    else:
        completed = completed.withColumn("gps_speed_kmh", F.lit(None).cast("double"))

    if milestones_df is not None:
        completed = completed.join(milestones_df, on="shipment_id", how="left").withColumn(
            "transit_hours",
            (F.unix_timestamp("delivered_at") - F.unix_timestamp("picked_up_at")) / F.lit(3600.0),
        )
    else:
        completed = completed.withColumn("transit_hours", F.lit(None).cast("double"))

    rows = completed.select(
        "carrier_id",
        "lane",
        "origin_lat",
        "origin_lon",
        "dest_lat",
        "dest_lon",
        "gps_speed_kmh",
        "transit_hours",
    ).collect()

    trips: list[dict] = []
    for r in rows:
        if r["gps_speed_kmh"] is not None:
            trips.append({"carrier_id": r["carrier_id"], "lane": r["lane"], "speed_kmh": r["gps_speed_kmh"]})
            continue
        if r["transit_hours"] is not None and r["transit_hours"] > 0:
            try:
                dist_km = haversine_km(r["origin_lat"], r["origin_lon"], r["dest_lat"], r["dest_lon"])
            except ValueError:
                continue
            trips.append(
                {
                    "carrier_id": r["carrier_id"],
                    "lane": r["lane"],
                    "distance_km": dist_km,
                    "transit_hours": r["transit_hours"],
                }
            )

    return estimate_carrier_lane_speeds(trips, default_speed_kmh=default_speed_kmh)


def _spark_haversine_col(lat1: F.Column, lon1: F.Column, lat2: F.Column, lon2: F.Column) -> F.Column:
    phi1 = F.radians(lat1)
    lam1 = F.radians(lon1)
    phi2 = F.radians(lat2)
    lam2 = F.radians(lon2)
    dphi = phi2 - phi1
    dlam = lam2 - lam1
    a = F.pow(F.sin(dphi / 2.0), 2) + F.cos(phi1) * F.cos(phi2) * F.pow(F.sin(dlam / 2.0), 2)
    clamped = F.least(F.lit(1.0), F.greatest(F.lit(0.0), a))
    return F.lit(2.0 * EARTH_RADIUS_KM) * F.asin(F.sqrt(clamped))


def enrich_shipment_status(
    spark: SparkSession,
    status_df: DataFrame,
    shipments_df: DataFrame,
    last_ping_df: DataFrame | None,
    speed_lookup: SpeedLookup,
    as_of_time: str | datetime | None = None,
) -> DataFrame:
    """Enrich live shipment_status rows with promised_date, avg_speed_kmh, ETA, and at_risk."""
    lane_rows = [
        (cid, lane, float(spd)) for (cid, lane), spd in speed_lookup.carrier_lane_speeds.items()
    ]
    lane_schema = T.StructType(
        [
            T.StructField("carrier_id", T.StringType(), False),
            T.StructField("lane", T.StringType(), False),
            T.StructField("_lane_speed_kmh", T.DoubleType(), False),
        ]
    )
    lane_df = F.broadcast(spark.createDataFrame(lane_rows, schema=lane_schema))

    carrier_rows = [(cid, float(spd)) for cid, spd in speed_lookup.carrier_speeds.items()]
    carrier_schema = T.StructType(
        [
            T.StructField("carrier_id", T.StringType(), False),
            T.StructField("_carrier_speed_kmh", T.DoubleType(), False),
        ]
    )
    carrier_df = F.broadcast(spark.createDataFrame(carrier_rows, schema=carrier_schema))

    ship_cols = shipments_df.select(
        "shipment_id",
        "carrier_id",
        "lane",
        "origin_lat",
        "origin_lon",
        "dest_lat",
        "dest_lon",
        "pickup_time",
        "promised_date",
    )

    # location / last_event_id are Role-2-owned columns. They exist on a Delta
    # table created by stream_job, but may be absent when status is derived
    # from raw events (no location/last_event_id in EVENT_SCHEMA). Add NULL
    # placeholders so the rest of the pipeline always sees the canonical columns.
    status_cols = [
        "shipment_id",
        "status",
        "event_time",
        "ingest_time",
    ]
    if "location" in status_df.columns:
        status_cols.append("location")
    else:
        status_cols.append(F.lit(None).cast("string").alias("location"))
    if "last_event_id" in status_df.columns:
        status_cols.append("last_event_id")
    else:
        status_cols.append(F.lit(None).cast("string").alias("last_event_id"))

    joined = status_df.select(*status_cols).join(
        ship_cols, on="shipment_id", how="left"
    )

    if last_ping_df is not None:
        ping_cols = last_ping_df.select(
            "shipment_id",
            F.col("lat").alias("_ping_lat"),
            F.col("lon").alias("_ping_lon"),
            F.col("ping_time").alias("_ping_time"),
        )
        joined = joined.join(ping_cols, on="shipment_id", how="left")
    else:
        joined = (
            joined.withColumn("_ping_lat", F.lit(None).cast("double"))
            .withColumn("_ping_lon", F.lit(None).cast("double"))
            .withColumn("_ping_time", F.lit(None).cast("timestamp"))
        )

    joined = joined.join(lane_df, on=["carrier_id", "lane"], how="left").join(
        carrier_df, on="carrier_id", how="left"
    )

    cur_lat = F.coalesce(F.col("_ping_lat"), F.col("origin_lat"))
    cur_lon = F.coalesce(F.col("_ping_lon"), F.col("origin_lon"))
    if as_of_time is not None:
        as_of_utc = parse_utc_timestamp(as_of_time).isoformat()
        ref_time = F.to_timestamp(F.lit(as_of_utc))
    else:
        ref_time = F.coalesce(F.col("_ping_time"), F.col("event_time"), F.col("pickup_time"))

    avg_speed = F.coalesce(
        F.col("_lane_speed_kmh"),
        F.col("_carrier_speed_kmh"),
        F.lit(float(speed_lookup.default_speed_kmh)),
    )

    valid_coords = (
        cur_lat.isNotNull()
        & cur_lon.isNotNull()
        & F.col("dest_lat").isNotNull()
        & F.col("dest_lon").isNotNull()
        & cur_lat.between(-90.0, 90.0)
        & F.col("dest_lat").between(-90.0, 90.0)
        & cur_lon.between(-180.0, 180.0)
        & F.col("dest_lon").between(-180.0, 180.0)
    )

    remaining_km = _spark_haversine_col(cur_lat, cur_lon, F.col("dest_lat"), F.col("dest_lon"))
    eta_seconds = (remaining_km / avg_speed) * F.lit(3600.0)

    eta_col = (
        F.when(
            (F.col("status") != F.lit("delivered"))
            & ref_time.isNotNull()
            & valid_coords
            & (avg_speed > F.lit(0.0)),
            F.timestamp_seconds(F.unix_timestamp(ref_time).cast("double") + eta_seconds),
        )
        .otherwise(F.lit(None).cast("timestamp"))
    )

    at_risk_col = (
        F.when(F.col("status") == F.lit("delivered"), F.lit(False))
        .when(eta_col.isNotNull() & F.col("promised_date").isNotNull(), eta_col > F.col("promised_date"))
        .otherwise(F.lit(False))
    )

    baseline_speed = float(speed_lookup.default_speed_kmh)
    overrun_hours = (eta_col.cast("double") - F.col("promised_date").cast("double")) / F.lit(3600.0)
    sla_pts = (
        F.when(eta_col.isNull() | F.col("promised_date").isNull(), F.lit(0.0))
        .when(overrun_hours > F.lit(0.0), F.least(F.lit(50.0), F.lit(30.0) + overrun_hours * F.lit(1.5)))
        .when(overrun_hours > F.lit(-12.0), ((F.lit(12.0) + overrun_hours) / F.lit(12.0)) * F.lit(15.0))
        .otherwise(F.lit(0.0))
    )

    dwell_hours = F.greatest(
        F.lit(0.0),
        (ref_time.cast("double") - F.col("event_time").cast("double")) / F.lit(3600.0),
    )
    is_port_or_customs = F.col("status").isin("at_port", "customs")
    dwell_pts = (
        F.when(ref_time.isNull() | F.col("event_time").isNull(), F.lit(0.0))
        .when(is_port_or_customs & (dwell_hours >= F.lit(48.0)), F.lit(30.0))
        .when(
            is_port_or_customs & (dwell_hours >= F.lit(24.0)),
            F.lit(15.0) + ((dwell_hours - F.lit(24.0)) / F.lit(24.0)) * F.lit(15.0),
        )
        .when(
            is_port_or_customs & (dwell_hours >= F.lit(12.0)),
            ((dwell_hours - F.lit(12.0)) / F.lit(12.0)) * F.lit(15.0),
        )
        .when((~is_port_or_customs) & (dwell_hours >= F.lit(48.0)), F.lit(25.0))
        .when(
            (~is_port_or_customs) & (dwell_hours >= F.lit(24.0)),
            ((dwell_hours - F.lit(24.0)) / F.lit(24.0)) * F.lit(25.0),
        )
        .otherwise(F.lit(0.0))
    )

    speed_pts = (
        F.when(
            avg_speed.isNotNull() & (avg_speed > F.lit(0.0)) & (avg_speed < F.lit(baseline_speed)),
            F.least(F.lit(20.0), ((F.lit(baseline_speed) - avg_speed) / F.lit(baseline_speed)) * F.lit(60.0)),
        )
        .otherwise(F.lit(0.0))
    )

    risk_score_col = (
        F.when(F.col("status") == F.lit("delivered"), F.lit(0))
        .otherwise(
            F.least(
                F.lit(100),
                F.greatest(F.lit(0), F.bround(sla_pts + dwell_pts + speed_pts, 0).cast("int")),
            )
        )
    )

    return joined.select(
        "shipment_id",
        "status",
        "event_time",
        "location",
        "last_event_id",
        "ingest_time",
        "promised_date",
        avg_speed.alias("avg_speed_kmh"),
        eta_col.alias("ETA"),
        at_risk_col.alias("at_risk"),
        risk_score_col.alias("delay_risk_score"),
    )


def upsert_shipment_status(
    spark: SparkSession,
    enriched_df: DataFrame,
    target_path: Path | str,
    sync_status: bool = False,
) -> None:
    """Merge ETA/at_risk/promised_date into silver/shipment_status Delta (or create if absent)."""
    spark.conf.set("spark.databricks.delta.schema.autoMerge.enabled", "true")
    target_uri = to_spark_uri(target_path)
    if DeltaTable.isDeltaTable(spark, target_uri):
        update_cols: dict[str, str] = {
            "ETA": "s.ETA",
            "at_risk": "s.at_risk",
            "promised_date": "s.promised_date",
            "avg_speed_kmh": "s.avg_speed_kmh",
            "delay_risk_score": "s.delay_risk_score",
        }
        if sync_status:
            existing_cols = set(spark.read.format("delta").load(target_uri).columns)
            keep_newer = "t.event_time IS NULL OR s.event_time >= t.event_time"
            for col in (
                "status",
                "event_time",
                "ingest_time",
                "location",
                "last_event_id",
                "ETA",
                "at_risk",
                "delay_risk_score",
            ):
                if col in existing_cols:
                    update_cols[col] = f"CASE WHEN {keep_newer} THEN s.{col} ELSE t.{col} END"
        (
            DeltaTable.forPath(spark, target_uri)
            .alias("t")
            .merge(enriched_df.alias("s"), "t.shipment_id = s.shipment_id")
            .whenMatchedUpdate(set=update_cols)
            .whenNotMatchedInsertAll()
            .execute()
        )
    else:
        (
            enriched_df.write.format("delta")
            .mode("overwrite")
            .option("overwriteSchema", "true")
            .save(target_uri)
        )


def _execute_eta_pipeline(
    spark: SparkSession,
    paths: BatchPaths,
    as_of_time: str | datetime | None = None,
    status_mode: Literal["streaming", "batch"] = "streaming",
) -> tuple[DataFrame, SpeedLookup]:
    shipments_df = _read_shipments(spark, paths)
    events_df = _read_events(spark, paths)
    status_df = _read_status(spark, paths, events_df, status_mode=status_mode)
    gps_df = _read_gps_all(spark, paths)
    last_ping_df = _read_last_ping(spark, paths, gps_df)

    speed_lookup = compute_carrier_lane_speeds(
        shipments_df=shipments_df,
        events_df=events_df,
        gps_df=gps_df,
        status_df=status_df,
    )
    enriched_df = enrich_shipment_status(
        spark=spark,
        status_df=status_df,
        shipments_df=shipments_df,
        last_ping_df=last_ping_df,
        speed_lookup=speed_lookup,
        as_of_time=as_of_time,
    )
    upsert_shipment_status(
        spark,
        enriched_df,
        paths.silver_shipment_status,
        sync_status=(status_mode == "batch"),
    )
    out_df = spark.read.format("delta").load(to_spark_uri(paths.silver_shipment_status))
    return out_df, speed_lookup


def run_eta_job(
    data_dir: str | Path | None = None,
    as_of_time: str | datetime | None = None,
    spark: SparkSession | None = None,
    status_mode: Literal["streaming", "batch"] = "streaming",
) -> list[dict[str, Any]]:
    """Execute end-to-end ETA enrichment, write silver/shipment_status Delta, and return materialized rows."""
    paths = build_batch_paths(data_dir=data_dir)
    owns_spark = spark is None and not has_active_spark()
    session = spark or get_batch_spark("lct-eta-job")
    try:
        out_df, _ = _execute_eta_pipeline(session, paths, as_of_time=as_of_time, status_mode=status_mode)
        return [row.asDict() for row in out_df.orderBy("shipment_id").collect()]
    finally:
        if owns_spark:
            session.stop()


def main() -> None:
    parser = argparse.ArgumentParser(description="Role 3 Spark Batch ETA & at_risk enrichment job")
    parser.add_argument("--data-dir", default=None, help="Override Lakehouse data directory (default TOWER_DATA_DIR or ./data)")
    parser.add_argument("--as-of-time", default=None, help="Optional UTC ISO timestamp override for deterministic replay")
    parser.add_argument(
        "--status-mode",
        choices=["streaming", "batch"],
        default="streaming",
        help="streaming: preserve Role 2 status/event_time; batch: sync newest Bronze status/event_time",
    )
    args = parser.parse_args()

    paths = build_batch_paths(data_dir=args.data_dir)
    spark = get_batch_spark("lct-eta-job")
    try:
        out_df, speed_lookup = _execute_eta_pipeline(
            spark,
            paths,
            as_of_time=args.as_of_time,
            status_mode=args.status_mode,
        )
        total = out_df.count()
        at_risk_count = out_df.filter(F.col("at_risk") == True).count()  # noqa: E712
        delivered_count = out_df.filter(F.col("status") == "delivered").count()
        print(
            f"ETA job complete -> {paths.silver_shipment_status} | "
            f"total={total}, delivered={delivered_count}, at_risk={at_risk_count}"
        )
        print("Carrier average speeds (km/h):", {k: round(v, 2) for k, v in sorted(speed_lookup.carrier_speeds.items())})
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
