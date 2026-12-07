"""Genuine PySpark & Spark SQL Big Data cleaning, standardization, integration, and Parquet persistence."""
from __future__ import annotations
from datetime import datetime, timezone
from pathlib import Path
import pandas as pd
from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import DoubleType, IntegerType
from backend.database import db
from backend.models import Dataset, PortReference, ProcessingJob, ProcessingLog
from bigdata.hive.hive_hdfs import upload_directory_to_webhdfs
from bigdata.spark_jobs.spark_manager import (
    get_spark_environment_info,
    get_spark_session,
    read_parquet_into_spark,
    write_spark_parquet,
)
from bigdata.validation.schema_validator import load_dataframe_preview


def _log(job_id: int, stage: str, message: str, level: str = "INFO"):
    entry = ProcessingLog(job_id=job_id, stage=stage, message=message, level=level)
    db.session.add(entry)
    db.session.commit()


def _load_raw_into_spark(spark: SparkSession, file_path: Path, file_format: str) -> DataFrame:
    fmt = file_format.lower()
    if fmt == "csv":
        return spark.read.option("header", True).option("inferSchema", True).option("multiLine", True).option("escape", '"').csv(str(file_path))
    pdf = load_dataframe_preview(file_path, file_format=fmt)
    if pdf.empty:
        raise ValueError("Dataset file contains 0 rows.")
    # Normalize object columns for Spark Arrow conversion
    for col in pdf.columns:
        if pdf[col].dtype == object:
            pdf[col] = pdf[col].where(pdf[col].notna(), None)
    return spark.createDataFrame(pdf)


def _rename_ci(df: DataFrame, mapping: dict[str, str]) -> DataFrame:
    existing = {c.lower(): c for c in df.columns}
    for src_lower, dest in mapping.items():
        if src_lower in existing and existing[src_lower] != dest:
            df = df.withColumnRenamed(existing[src_lower], dest)
    return df


def _clean_daily_port_activity(spark: SparkSession, df: DataFrame) -> tuple[DataFrame, int, int, int]:
    """Standardize, deduplicate, and validate daily port activity using PySpark."""
    input_count = df.count()
    df = _rename_ci(df, {
        "portid": "port_id",
        "portname": "port_name",
        "iso3": "iso3",
        "port_calls": "portcalls",
        "vessel_calls": "portcalls",
        "import_est": "import_tons",
        "export_est": "export_tons",
        "import": "import_tons",
        "export": "export_tons",
    })

    if "port_id" not in df.columns and "port_name" in df.columns:
        df = df.withColumn("port_id", F.upper(F.regexp_replace(F.col("port_name"), r"[^A-Za-z0-9]", "_")))
    if "port_name" not in df.columns:
        df = df.withColumn("port_name", F.col("port_id"))

    df = df.withColumn("port_id", F.trim(F.col("port_id").cast("string")))
    df = df.withColumn("port_name", F.trim(F.col("port_name").cast("string")))
    if "country" in df.columns:
        df = df.withColumn("country", F.trim(F.col("country").cast("string")))
    else:
        df = df.withColumn("country", F.lit("Unknown"))
    if "iso3" not in df.columns:
        df = df.withColumn("iso3", F.lit(None).cast("string"))

    # Standardize date
    if "date" in df.columns:
        df = df.withColumn("activity_date", F.to_date(F.col("date").cast("string")))
    elif "year" in df.columns:
        df = df.withColumn("activity_date", F.to_date(F.concat_ws("-", F.col("year"), F.lit("01"), F.lit("01"))))
    else:
        df = df.withColumn("activity_date", F.lit(None).cast("date"))

    df = df.withColumn("year", F.coalesce(F.col("year").cast(IntegerType()), F.year("activity_date")) if "year" in df.columns else F.year("activity_date"))
    df = df.withColumn("month", F.coalesce(F.col("month").cast(IntegerType()), F.month("activity_date")) if "month" in df.columns else F.month("activity_date"))
    df = df.withColumn("day", F.coalesce(F.col("day").cast(IntegerType()), F.dayofmonth("activity_date")) if "day" in df.columns else F.dayofmonth("activity_date"))

    numeric_cols = [
        "portcalls", "portcalls_container", "portcalls_dry_bulk", "portcalls_general_cargo",
        "portcalls_roro", "portcalls_tanker", "portcalls_cargo",
        "import_tons", "import_container", "import_dry_bulk", "import_general_cargo",
        "import_roro", "import_tanker", "import_cargo",
        "export_tons", "export_container", "export_dry_bulk", "export_general_cargo",
        "export_roro", "export_tanker", "export_cargo",
    ]
    for c in numeric_cols:
        if c in df.columns:
            df = df.withColumn(c, F.coalesce(F.col(c).cast(DoubleType()), F.lit(0.0)))
        else:
            df = df.withColumn(c, F.lit(0.0))

    # Reject invalid rows missing port_id or activity_date or negative portcalls
    valid_df = df.filter(
        F.col("port_id").isNotNull()
        & (F.length("port_id") > 0)
        & F.col("activity_date").isNotNull()
        & (F.col("portcalls") >= 0)
    )
    valid_count = valid_df.count()
    rejected_count = input_count - valid_count

    dedup_df = valid_df.dropDuplicates(["port_id", "activity_date"])
    output_count = dedup_df.count()
    duplicate_count = valid_count - output_count

    selected_cols = [
        "activity_date", "year", "month", "day", "port_id", "port_name", "country", "iso3",
        "portcalls", "portcalls_container", "portcalls_dry_bulk", "portcalls_general_cargo",
        "portcalls_roro", "portcalls_tanker", "portcalls_cargo",
        "import_tons", "import_container", "import_dry_bulk", "import_general_cargo",
        "import_roro", "import_tanker", "import_cargo",
        "export_tons", "export_container", "export_dry_bulk", "export_general_cargo",
        "export_roro", "export_tanker", "export_cargo",
    ]
    return dedup_df.select(*selected_cols), input_count, output_count, rejected_count, duplicate_count


def _clean_daily_chokepoints(spark: SparkSession, df: DataFrame) -> tuple[DataFrame, int, int, int, int]:
    input_count = df.count()
    df = _rename_ci(df, {
        "portid": "chokepoint_id",
        "portname": "chokepoint_name",
        "chokepointid": "chokepoint_id",
        "transit_calls": "n_total",
    })
    if "chokepoint_name" not in df.columns:
        df = df.withColumn("chokepoint_name", F.col("chokepoint_id"))
    df = df.withColumn("chokepoint_id", F.trim(F.col("chokepoint_id").cast("string")))
    df = df.withColumn("chokepoint_name", F.trim(F.col("chokepoint_name").cast("string")))
    if "date" in df.columns:
        df = df.withColumn("activity_date", F.to_date(F.col("date").cast("string")))
    else:
        df = df.withColumn("activity_date", F.lit(None).cast("date"))
    df = df.withColumn("year", F.coalesce(F.col("year").cast(IntegerType()), F.year("activity_date")) if "year" in df.columns else F.year("activity_date"))
    df = df.withColumn("month", F.coalesce(F.col("month").cast(IntegerType()), F.month("activity_date")) if "month" in df.columns else F.month("activity_date"))

    num_cols = [
        "n_container", "n_dry_bulk", "n_general_cargo", "n_roro", "n_tanker", "n_cargo", "n_total",
        "capacity_container", "capacity_dry_bulk", "capacity_general_cargo", "capacity_roro",
        "capacity_tanker", "capacity_cargo", "capacity",
    ]
    for c in num_cols:
        if c in df.columns:
            df = df.withColumn(c, F.coalesce(F.col(c).cast(DoubleType()), F.lit(0.0)))
        else:
            df = df.withColumn(c, F.lit(0.0))

    valid_df = df.filter(F.col("chokepoint_id").isNotNull() & F.col("activity_date").isNotNull() & (F.col("n_total") >= 0))
    valid_count = valid_df.count()
    rejected = input_count - valid_count
    dedup_df = valid_df.dropDuplicates(["chokepoint_id", "activity_date"])
    output_count = dedup_df.count()
    dups = valid_count - output_count
    cols = ["activity_date", "year", "month", "chokepoint_id", "chokepoint_name"] + num_cols
    return dedup_df.select(*cols), input_count, output_count, rejected, dups


def _clean_port_reference(spark: SparkSession, df: DataFrame, entity_type: str = "port") -> tuple[DataFrame, int, int, int, int]:
    input_count = df.count()
    df = _rename_ci(df, {
        "portid": "port_id",
        "portname": "port_name",
        "fullname": "full_name",
        "iso3": "iso3",
        "lat": "latitude",
        "lon": "longitude",
        "locode": "locode",
        "vessel_count_roro": "vessel_count_roro",
        "share_country_maritime_import": "share_country_import",
        "share_country_maritime_export": "share_country_export",
    })
    for c in ["port_id", "port_name", "full_name", "country", "iso3", "continent", "locode", "industry_top1", "industry_top2", "industry_top3"]:
        if c not in df.columns:
            df = df.withColumn(c, F.lit(None).cast("string"))
        else:
            df = df.withColumn(c, F.trim(F.col(c).cast("string")))

    for c in ["latitude", "longitude", "share_country_import", "share_country_export",
              "vessel_count_container", "vessel_count_dry_bulk", "vessel_count_general_cargo",
              "vessel_count_roro", "vessel_count_tanker"]:
        if c not in df.columns:
            df = df.withColumn(c, F.lit(0.0).cast(DoubleType()) if c.startswith("vessel_count_") else F.lit(None).cast(DoubleType()))
        else:
            df = df.withColumn(c, F.col(c).cast(DoubleType()))

    if "vessel_count_total" not in df.columns:
        df = df.withColumn("vessel_count_total", F.lit(0).cast(IntegerType()))
    else:
        df = df.withColumn("vessel_count_total", F.coalesce(F.col("vessel_count_total").cast(IntegerType()), F.lit(0)))

    df = df.withColumn("entity_type", F.lit(entity_type))
    valid_df = df.filter(F.col("port_id").isNotNull() & F.col("port_name").isNotNull() & F.col("latitude").isNotNull() & F.col("longitude").isNotNull())
    valid_count = valid_df.count()
    rejected = input_count - valid_count
    dedup_df = valid_df.dropDuplicates(["port_id"])
    output_count = dedup_df.count()
    dups = valid_count - output_count
    cols = [
        "port_id", "port_name", "full_name", "entity_type", "country", "iso3", "continent",
        "locode", "latitude", "longitude", "vessel_count_total",
        "vessel_count_container", "vessel_count_dry_bulk", "vessel_count_general_cargo",
        "vessel_count_roro", "vessel_count_tanker",
        "industry_top1", "industry_top2", "industry_top3", "share_country_import", "share_country_export",
    ]
    return dedup_df.select(*cols), input_count, output_count, rejected, dups


def _clean_cppi(spark: SparkSession, df: DataFrame) -> tuple[DataFrame, int, int, int, int]:
    input_count = df.count()
    rename_map = {}
    for col in df.columns:
        cl = col.strip().lower()
        if cl == "port":
            rename_map[col] = "port_name"
        elif cl in ("un/locode", "locode"):
            rename_map[col] = "locode"
        elif cl in ("territory", "country"):
            rename_map[col] = "country"
        elif cl == "world bank region":
            rename_map[col] = "wb_region"
        elif cl == "maritime services region":
            rename_map[col] = "maritime_region"
        elif cl == "world bank income group":
            rename_map[col] = "income_group"
        elif cl == "rank 2025":
            rename_map[col] = "rank_latest"
        elif cl == "berth hours in % of port hours":
            rename_map[col] = "berth_hours_pct"
        elif cl == "statistical index":
            rename_map[col] = "statistical_index"
        elif cl == "administrative index":
            rename_map[col] = "administrative_index"
        elif cl == "number of calls in sample":
            rename_map[col] = "sample_calls"
        elif cl.startswith("cppi "):
            yr = cl.replace("cppi ", "").strip()
            rename_map[col] = f"cppi_{yr}"

    for old, new in rename_map.items():
        if old != new:
            df = df.withColumnRenamed(old, new)

    for c in ["port_name", "locode", "country", "wb_region", "maritime_region", "income_group"]:
        if c not in df.columns:
            df = df.withColumn(c, F.lit(None).cast("string"))
        else:
            df = df.withColumn(c, F.trim(F.col(c).cast("string")))

    num_cols = [c for c in df.columns if c.startswith("cppi_") or c in ("rank_latest", "berth_hours_pct", "statistical_index", "administrative_index", "sample_calls")]
    for c in num_cols:
        df = df.withColumn(c, F.col(c).cast(DoubleType()))

    # Create explicit latest_cppi_score without combining incompatible metrics
    score_candidates = [c for c in ("cppi_2025", "cppi_2024", "cppi_2023", "cppi_2022", "cppi_2021", "cppi_2020") if c in df.columns]
    if score_candidates:
        df = df.withColumn("latest_cppi_score", F.coalesce(*[F.col(c) for c in score_candidates]))
    else:
        df = df.withColumn("latest_cppi_score", F.lit(None).cast(DoubleType()))

    valid_df = df.filter(F.col("port_name").isNotNull() & (F.length("port_name") > 0))
    valid_count = valid_df.count()
    rejected = input_count - valid_count
    dedup_key = ["locode"] if "locode" in valid_df.columns else ["port_name", "country"]
    dedup_df = valid_df.dropDuplicates(dedup_key)
    output_count = dedup_df.count()
    dups = valid_count - output_count
    return dedup_df, input_count, output_count, rejected, dups


def _clean_unctad_lsci(spark: SparkSession, df: DataFrame) -> tuple[DataFrame, int, int, int, int]:
    input_count = df.count()
    df = _rename_ci(df, {
        "ref_area": "country_iso3",
        "time_period": "time_period",
        "obs_value": "lsci_value",
        "indicator": "indicator",
        "unit_measure": "unit_measure",
    })
    df = df.withColumn("country_iso3", F.trim(F.col("country_iso3").cast("string")))
    df = df.withColumn("time_period", F.trim(F.col("time_period").cast("string")))
    df = df.withColumn("lsci_value", F.col("lsci_value").cast(DoubleType()))
    df = df.withColumn("year", F.regexp_extract(F.col("time_period"), r"^(\d{4})", 1).cast(IntegerType()))

    valid_df = df.filter(F.col("country_iso3").isNotNull() & F.col("time_period").isNotNull() & F.col("lsci_value").isNotNull())
    valid_count = valid_df.count()
    rejected = input_count - valid_count
    dedup_df = valid_df.dropDuplicates(["country_iso3", "time_period", "indicator"])
    output_count = dedup_df.count()
    dups = valid_count - output_count
    cols = [c for c in ["country_iso3", "time_period", "year", "lsci_value", "indicator", "unit_measure", "FREQ"] if c in dedup_df.columns]
    return dedup_df.select(*cols), input_count, output_count, rejected, dups


def _clean_maritime_connections(spark: SparkSession, df: DataFrame) -> tuple[DataFrame, int, int, int, int]:
    input_count = df.count()
    for c in ["from_id", "to_id", "from_name", "to_name", "from_iso3", "to_iso3", "from_country", "to_country"]:
        if c in df.columns:
            df = df.withColumn(c, F.trim(F.col(c).cast("string")))
        else:
            df = df.withColumn(c, F.lit(None).cast("string"))

    for c in ["distance", "transit_days", "from_lat", "from_lon", "to_lat", "to_lon"]:
        if c in df.columns:
            df = df.withColumn(c, F.col(c).cast(DoubleType()))
        else:
            df = df.withColumn(c, F.lit(None).cast(DoubleType()))

    valid_df = df.filter(F.col("from_id").isNotNull() & F.col("to_id").isNotNull() & (F.col("distance") > 0))
    valid_count = valid_df.count()
    rejected = input_count - valid_count
    dedup_df = valid_df.dropDuplicates(["from_id", "to_id"])
    output_count = dedup_df.count()
    dups = valid_count - output_count
    cols = [
        "from_id", "to_id", "from_name", "to_name", "from_iso3", "to_iso3",
        "from_country", "to_country", "distance", "transit_days",
        "from_lat", "from_lon", "to_lat", "to_lon",
    ]
    return dedup_df.select(*cols), input_count, output_count, rejected, dups


def _sync_port_reference_mysql(parquet_dir: Path, entity_type: str):
    """Upsert verified port/chokepoint reference coordinates into MySQL port_reference."""
    import pyarrow.parquet as pq
    files = sorted(parquet_dir.glob("*.parquet"))
    if not files:
        return 0
    pdf = pd.concat([pq.read_table(f).to_pandas() for f in files], ignore_index=True)
    count = 0
    existing = {r.port_id: r for r in PortReference.query.all()}
    for _, row in pdf.iterrows():
        pid = str(row.get("port_id") or "").strip()
        if not pid:
            continue
        rec = existing.get(pid)
        if not rec:
            rec = PortReference(port_id=pid)
            db.session.add(rec)
            existing[pid] = rec
        rec.port_name = str(row.get("port_name") or pid)[:160]
        rec.full_name = str(row.get("full_name") or rec.port_name)[:220]
        rec.entity_type = entity_type
        rec.country = None if pd.isna(row.get("country")) else str(row.get("country"))[:120]
        rec.iso3 = None if pd.isna(row.get("iso3")) else str(row.get("iso3"))[:10]
        rec.continent = None if pd.isna(row.get("continent")) else str(row.get("continent"))[:80]
        rec.region = rec.continent
        rec.locode = None if pd.isna(row.get("locode")) else str(row.get("locode"))[:20]
        rec.latitude = None if pd.isna(row.get("latitude")) else float(row.get("latitude"))
        rec.longitude = None if pd.isna(row.get("longitude")) else float(row.get("longitude"))
        rec.vessel_count_total = 0 if pd.isna(row.get("vessel_count_total")) else int(row.get("vessel_count_total"))
        rec.industry_top1 = None if pd.isna(row.get("industry_top1")) else str(row.get("industry_top1"))[:120]
        rec.industry_top2 = None if pd.isna(row.get("industry_top2")) else str(row.get("industry_top2"))[:120]
        rec.industry_top3 = None if pd.isna(row.get("industry_top3")) else str(row.get("industry_top3"))[:120]
        rec.share_country_import = None if pd.isna(row.get("share_country_import")) else float(row.get("share_country_import"))
        rec.share_country_export = None if pd.isna(row.get("share_country_export")) else float(row.get("share_country_export"))
        rec.source_name = "IMF PortWatch"
        count += 1
    db.session.commit()
    return count


def run_processing_job(dataset: Dataset, job: ProcessingJob, app_config: dict) -> ProcessingJob:
    """Execute a genuine PySpark + Spark SQL processing job for a dataset."""
    env_info = get_spark_environment_info(app_config)
    processed_base = Path(app_config["PROCESSED_DATA_DIR"])
    processed_base.mkdir(parents=True, exist_ok=True)

    job.status = "running"
    job.execution_mode = env_info["execution_mode"]
    job.spark_master = env_info["spark_master"]
    job.hdfs_enabled = env_info["hdfs"]["available"]
    job.hive_enabled = env_info["hive"]["available"]
    db.session.commit()

    dataset.status = "processing"
    db.session.commit()

    try:
        _log(job.id, "INIT", f"Initialized {env_info['execution_mode']} on master={env_info['spark_master']}")
        spark = get_spark_session(
            app_name=app_config.get("SPARK_APP_NAME", "PortPulse-Analytics-Engine"),
            master=env_info["spark_master"],
            driver_memory=app_config.get("SPARK_DRIVER_MEMORY", "2g"),
            hive_uri=app_config.get("HIVE_METASTORE_URI", "") if env_info["hive"]["available"] else "",
        )

        raw_path = Path(dataset.stored_raw_path)
        if not raw_path.exists():
            raise FileNotFoundError(f"Raw dataset file missing: {raw_path}")

        _log(job.id, "INGEST_RAW", f"Reading raw {dataset.file_format.upper()} file into Spark DataFrame: {raw_path.name}")
        raw_df = _load_raw_into_spark(spark, raw_path, dataset.file_format)

        _log(job.id, "CLEAN_VALIDATE", f"Executing PySpark schema validation, deduplication & standardization for category={dataset.category}")

        target_subdir = dataset.category
        if dataset.category == "daily_port_activity":
            cleaned_df, in_cnt, out_cnt, rej_cnt, dup_cnt = _clean_daily_port_activity(spark, raw_df)
        elif dataset.category == "chokepoint_activity":
            cleaned_df, in_cnt, out_cnt, rej_cnt, dup_cnt = _clean_daily_chokepoints(spark, raw_df)
        elif dataset.category in ("port_reference", "geographic_port_location"):
            etype = "chokepoint" if dataset.category == "geographic_port_location" or "chokepoint" in dataset.name.lower() else "port"
            target_subdir = "chokepoint_reference" if etype == "chokepoint" else "port_reference"
            cleaned_df, in_cnt, out_cnt, rej_cnt, dup_cnt = _clean_port_reference(spark, raw_df, entity_type=etype)
        elif dataset.category == "port_performance":
            cleaned_df, in_cnt, out_cnt, rej_cnt, dup_cnt = _clean_cppi(spark, raw_df)
        elif dataset.category == "shipping_connectivity":
            cleaned_df, in_cnt, out_cnt, rej_cnt, dup_cnt = _clean_unctad_lsci(spark, raw_df)
        elif dataset.category == "maritime_connections":
            cleaned_df, in_cnt, out_cnt, rej_cnt, dup_cnt = _clean_maritime_connections(spark, raw_df)
        else:
            in_cnt = raw_df.count()
            cleaned_df = raw_df.dropDuplicates()
            out_cnt = cleaned_df.count()
            rej_cnt = 0
            dup_cnt = in_cnt - out_cnt
            target_subdir = f"custom_{dataset.dataset_uid}"

        # Tag synthetic vs genuine data explicitly in the processed layer
        cleaned_df = cleaned_df.withColumn("is_synthetic", F.lit(bool(dataset.is_synthetic)))

        # Write processed Parquet layer (separate directory for synthetic samples so genuine data is never mixed)
        if dataset.is_synthetic:
            out_dir = processed_base / "synthetic" / target_subdir
        else:
            out_dir = processed_base / target_subdir

        pq_path, writer_note = write_spark_parquet(cleaned_df, out_dir)
        _log(job.id, "PARQUET_WRITE", f"Stored {out_cnt} cleaned records to {pq_path} ({writer_note})")

        # Run Spark SQL analytical aggregation & verification on processed Parquet
        spark_pq_df = read_parquet_into_spark(spark, out_dir)
        view_name = f"vw_{target_subdir}"
        spark_pq_df.createOrReplaceTempView(view_name)
        sql_count = spark.sql(f"SELECT COUNT(*) AS cnt FROM {view_name}").collect()[0]["cnt"]
        _log(job.id, "SPARK_SQL", f"Verified Spark SQL view `{view_name}` with {sql_count} queryable Parquet rows.")

        # Integrate port reference into MySQL for fast geospatial filtering
        if target_subdir in ("port_reference", "chokepoint_reference") and not dataset.is_synthetic:
            synced = _sync_port_reference_mysql(Path(pq_path), "chokepoint" if target_subdir == "chokepoint_reference" else "port")
            _log(job.id, "REFERENCE_SYNC", f"Synced {synced} verified coordinates into MySQL port_reference table.")

        # Optional HDFS WebHDFS replication when configured and reachable
        if env_info["hdfs"]["available"]:
            ok_hdfs, msg_hdfs = upload_directory_to_webhdfs(
                pq_path,
                app_config.get("HDFS_NAMENODE_URL", ""),
                f"{app_config.get('HDFS_BASE_PATH', '/portpulse')}/processed/{target_subdir}",
            )
            _log(job.id, "HDFS_SYNC", msg_hdfs, level="INFO" if ok_hdfs else "WARNING")

        # Optional Hive Metastore table registration when configured and reachable
        if env_info["hive"]["available"]:
            hive_db = app_config.get("HIVE_DATABASE", "portpulse_analytics")
            spark.sql(f"CREATE DATABASE IF NOT EXISTS {hive_db}")
            spark.sql(f"CREATE TABLE IF NOT EXISTS {hive_db}.{target_subdir} USING PARQUET LOCATION '{pq_path}'")
            _log(job.id, "HIVE_REGISTER", f"Registered Hive table {hive_db}.{target_subdir}")

        # Build integrated analytical summary if daily_port_activity & port_reference both exist
        if target_subdir in ("daily_port_activity", "port_reference") and not dataset.is_synthetic:
            daily_dir = processed_base / "daily_port_activity"
            ref_dir = processed_base / "port_reference"
            if daily_dir.exists() and ref_dir.exists():
                d_df = read_parquet_into_spark(spark, daily_dir)
                r_df = read_parquet_into_spark(spark, ref_dir)
                d_df.createOrReplaceTempView("daily_ports")
                r_df.createOrReplaceTempView("ports_ref")
                integrated = spark.sql("""
                    SELECT
                        d.*,
                        COALESCE(r.continent, 'Unclassified') AS region,
                        r.latitude,
                        r.longitude,
                        r.locode
                    FROM daily_ports d
                    LEFT JOIN ports_ref r ON d.port_id = r.port_id
                """)
                int_path, _ = write_spark_parquet(integrated, processed_base / "integrated_port_activity")
                _log(job.id, "SPARK_INTEGRATE", f"Integrated daily activity with port coordinates/regions at {int_path}")

        job.status = "completed"
        job.input_row_count = int(in_cnt)
        job.output_row_count = int(out_cnt)
        job.rejected_row_count = int(rej_cnt)
        job.duplicate_row_count = int(dup_cnt)
        job.output_parquet_path = pq_path
        job.completed_at = datetime.now(timezone.utc).replace(tzinfo=None)
        job.metrics_json = {
            "spark_sql_verified_rows": int(sql_count),
            "writer_backend": writer_note,
            "target_layer": target_subdir,
        }

        dataset.status = "processed"
        dataset.processed_parquet_path = pq_path
        dataset.row_count = int(out_cnt)
        dataset.duplicate_row_count = int(dup_cnt)
        db.session.commit()
        _log(job.id, "COMPLETE", f"Job {job.job_uid} completed successfully: in={in_cnt}, out={out_cnt}, rejected={rej_cnt}, duplicates={dup_cnt}")
        return job

    except Exception as exc:
        db.session.rollback()
        job.status = "failed"
        job.error_message = str(exc)
        job.completed_at = datetime.now(timezone.utc).replace(tzinfo=None)
        dataset.status = "failed"
        db.session.commit()
        _log(job.id, "ERROR", f"Pipeline failed: {exc}", level="ERROR")
        return job
