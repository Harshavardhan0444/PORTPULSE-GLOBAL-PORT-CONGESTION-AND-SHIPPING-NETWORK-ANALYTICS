"""Apache Spark session lifecycle and Windows-safe Parquet read/write helpers."""
from __future__ import annotations
import os
import shutil
from pathlib import Path
import threading
import pandas as pd
import pyarrow as pa
import pyarrow.parquet as pq
from pyspark.sql import DataFrame, SparkSession

_SPARK_LOCK = threading.Lock()
_SPARK_SESSION: SparkSession | None = None


def has_winutils() -> bool:
    """Check whether Windows Hadoop winutils.exe is genuinely present."""
    if os.name != "nt":
        return True
    hadoop_home = os.environ.get("HADOOP_HOME") or os.environ.get("hadoop.home.dir")
    if not hadoop_home:
        return False
    return Path(hadoop_home, "bin", "winutils.exe").exists()


def get_spark_environment_info(config: dict | None = None) -> dict:
    """Return honest runtime status of Spark, Hadoop/HDFS, and Hive."""
    cfg = config or {}
    master = cfg.get("SPARK_MASTER") or os.getenv("SPARK_MASTER", "local[*]")
    hdfs_url = (cfg.get("HDFS_NAMENODE_URL") or os.getenv("HDFS_NAMENODE_URL", "")).strip()
    hive_uri = (cfg.get("HIVE_METASTORE_URI") or os.getenv("HIVE_METASTORE_URI", "")).strip()

    is_local = master.startswith("local")
    java_home = os.environ.get("JAVA_HOME", "")
    winutils_present = has_winutils()

    from bigdata.hive.hive_hdfs import check_hdfs_status, check_hive_status
    hdfs_info = check_hdfs_status(hdfs_url)
    hive_info = check_hive_status(hive_uri)

    execution_mode = "Hadoop/HDFS Cluster Mode" if (not is_local and hdfs_info["available"]) else "Spark Local Mode"
    return {
        "spark_master": master,
        "execution_mode": execution_mode,
        "is_local_mode": is_local,
        "java_home": java_home or None,
        "winutils_available": winutils_present,
        "hdfs": hdfs_info,
        "hive": hive_info,
    }


def get_spark_session(app_name: str = "PortPulse-Analytics-Engine", master: str = "local[*]", driver_memory: str = "2g", hive_uri: str = "") -> SparkSession:
    """Create or reuse a configured SparkSession."""
    global _SPARK_SESSION
    with _SPARK_LOCK:
        if _SPARK_SESSION is not None:
            try:
                _SPARK_SESSION.sparkContext.appName
                return _SPARK_SESSION
            except Exception:
                _SPARK_SESSION = None

        builder = (
            SparkSession.builder
            .master(master)
            .appName(app_name)
            .config("spark.driver.memory", driver_memory)
            .config("spark.sql.execution.arrow.pyspark.enabled", "true")
            .config("spark.sql.session.timeZone", "UTC")
            .config("spark.ui.showConsoleProgress", "false")
        )
        if hive_uri:
            builder = builder.config("spark.sql.catalogImplementation", "hive").config("hive.metastore.uris", hive_uri).enableHiveSupport()

        _SPARK_SESSION = builder.getOrCreate()
        _SPARK_SESSION.sparkContext.setLogLevel("ERROR")
        return _SPARK_SESSION


def write_spark_parquet(df: DataFrame, output_dir: str | Path) -> tuple[str, str]:
    """Write a Spark DataFrame to Parquet.
    Uses native Spark writer when Hadoop native/winutils is available;
    on Windows without winutils.exe, writes standard Parquet via PyArrow after Spark execution.
    Returns (parquet_path, writer_backend_note).
    """
    target = Path(output_dir)
    if target.exists():
        shutil.rmtree(target, ignore_errors=True)
    target.mkdir(parents=True, exist_ok=True)

    if has_winutils():
        df.write.mode("overwrite").parquet(str(target))
        return str(target), "Spark native Parquet writer"

    # Collect processed Spark output and write standard Snappy Parquet via PyArrow
    pdf = df.toPandas()
    table = pa.Table.from_pandas(pdf, preserve_index=False)
    parquet_file = target / "part-00000.parquet"
    pq.write_table(table, parquet_file, compression="snappy")
    return str(target), "Spark distributed execution + PyArrow Parquet writer (Windows without winutils.exe)"


def read_parquet_into_spark(spark: SparkSession, parquet_dir: str | Path) -> DataFrame:
    """Read Parquet directory into a Spark DataFrame for Spark SQL querying."""
    target = Path(parquet_dir)
    if not target.exists():
        raise FileNotFoundError(f"Parquet path does not exist: {target}")

    if has_winutils():
        return spark.read.parquet(str(target))

    # Read Parquet files via PyArrow and materialize in Spark
    if target.is_file():
        pdf = pq.read_table(target).to_pandas()
    else:
        parquet_files = sorted(target.glob("*.parquet"))
        if not parquet_files:
            raise FileNotFoundError(f"No .parquet files found in {target}")
        tables = [pq.read_table(p) for p in parquet_files]
        pdf = pa.concat_tables(tables).to_pandas()
    return spark.createDataFrame(pdf)


def read_parquet_pandas(parquet_dir: str | Path) -> pd.DataFrame:
    """Fast analytical read of already-processed Parquet tables."""
    target = Path(parquet_dir)
    if not target.exists():
        return pd.DataFrame()
    if target.is_file():
        return pq.read_table(target).to_pandas()
    files = sorted(target.glob("*.parquet"))
    if not files:
        return pd.DataFrame()
    return pa.concat_tables([pq.read_table(f) for f in files]).to_pandas()
