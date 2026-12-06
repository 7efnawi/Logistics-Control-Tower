"""Shared SparkSession factory and streaming table/heartbeat helpers."""
from datetime import datetime, timezone
from pathlib import Path

from delta.tables import DeltaTable
from pyspark.sql import SparkSession
from pyspark.sql.types import StructType

try:
    from spark.batch_config import get_batch_spark, is_remote_uri, to_spark_uri
except ImportError:  # pragma: no cover - direct script execution from inside spark/
    from batch_config import get_batch_spark, is_remote_uri, to_spark_uri


def get_spark(app_name: str = "tower-streaming") -> SparkSession:
    """Return a Delta-enabled SparkSession configured consistently with batch jobs."""
    return get_batch_spark(app_name=app_name, shuffle_partitions=4)


def ensure_delta_table(spark: SparkSession, path: Path | str, schema: StructType) -> None:
    """Create an empty Delta table at ``path`` if missing; refuse non-empty non-Delta targets."""
    uri = to_spark_uri(path)
    if DeltaTable.isDeltaTable(spark, uri):
        return
    if is_remote_uri(path):
        hpath = spark._jvm.org.apache.hadoop.fs.Path(uri)
        fs = hpath.getFileSystem(spark._jsc.hadoopConfiguration())
        if fs.exists(hpath) and len(fs.listStatus(hpath)) > 0:
            raise RuntimeError(f"Refusing to overwrite non-Delta target at {uri}")
    else:
        local_path = Path(path)
        if local_path.exists() and (local_path.is_file() or any(local_path.iterdir())):
            raise RuntimeError(f"Refusing to overwrite non-Delta target at {local_path}")
        local_path.parent.mkdir(parents=True, exist_ok=True)
    (
        spark.createDataFrame([], schema)
        .write.format("delta")
        .mode("overwrite")
        .save(uri)
    )


def heartbeat_loop(query, heartbeat_path: Path | str, every_seconds: int = 30) -> None:
    """Refresh local supervisor heartbeat periodically while a StreamingQuery stays active."""
    local_hb = None if is_remote_uri(heartbeat_path) else Path(heartbeat_path)
    if local_hb is not None:
        local_hb.parent.mkdir(parents=True, exist_ok=True)
    while query.isActive:
        if local_hb is not None:
            tmp_hb = local_hb.with_suffix(".tmp")
            tmp_hb.write_text(datetime.now(timezone.utc).isoformat() + "\n", encoding="utf-8")
            tmp_hb.replace(local_hb)
        query.awaitTermination(every_seconds)
