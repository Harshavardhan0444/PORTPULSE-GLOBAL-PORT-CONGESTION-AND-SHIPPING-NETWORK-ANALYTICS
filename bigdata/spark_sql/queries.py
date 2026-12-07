"""Spark SQL analytical query runner for all 12 Big Data Analytics operations."""
from __future__ import annotations
from pathlib import Path
import pandas as pd
from bigdata.spark_jobs.spark_manager import get_spark_session, read_parquet_into_spark


class SparkSQLAnalyticsRunner:
    """Executes real Spark SQL analytical queries over processed Parquet datasets."""

    def __init__(self, processed_dir: str | Path, app_config: dict | None = None):
        self.processed_dir = Path(processed_dir)
        self.app_config = app_config or {}

    def _get_table_path(self, layer_name: str) -> Path | None:
        if layer_name == "daily_port_activity":
            integrated = self.processed_dir / "integrated_port_activity"
            if integrated.exists() and list(integrated.glob("*.parquet")):
                return integrated
        p = self.processed_dir / layer_name
        if p.exists() and list(p.glob("*.parquet")):
            return p
        return None

    def run_sql(self, views: dict[str, str], query: str) -> list[dict]:
        """Load required Parquet layers into Spark temp views and execute Spark SQL."""
        spark = get_spark_session(
            app_name=self.app_config.get("SPARK_APP_NAME", "PortPulse-Analytics-Engine"),
            master=self.app_config.get("SPARK_MASTER", "local[*]"),
            driver_memory=self.app_config.get("SPARK_DRIVER_MEMORY", "2g"),
        )
        for view_name, layer_name in views.items():
            path = self._get_table_path(layer_name)
            if path is None:
                return []
            df = read_parquet_into_spark(spark, path)
            df.createOrReplaceTempView(view_name)
        res_df = spark.sql(query)
        return [row.asDict(recursive=True) for row in res_df.collect()]
