# PortPulse Big Data Processing Workflow

1. **Collection**: External collectors or manual file uploads persist original unmodified files in `datasets/raw/` or `storage/uploads/` alongside `.meta.json` provenance records.
2. **Profiling & Schema Validation**: `bigdata/validation/schema_validator.py` inspects column names, data types, missing counts, duplicate counts, and date coverage.
3. **PySpark Execution**: `bigdata/preprocessing/pipeline.py` loads raw data into an Apache Spark DataFrame, standardizes identifiers and dates (`to_date`), casts numeric fields, filters invalid/negative records, and deduplicates via `dropDuplicates()`.
4. **Parquet Persistence & Spark SQL Verification**: Cleaned DataFrames are saved in Snappy Parquet format under `datasets/processed/<category>/`, reloaded into Spark temp views (`vw_<category>`), and verified via Spark SQL.
5. **Cross-Source Integration**: `daily_port_activity` is joined in Spark SQL with `port_reference` on `port_id` to enrich daily observations with verified coordinates, `locode`, and `region` (`integrated_port_activity`).
6. **Optional Cluster Integration**: When `HDFS_NAMENODE_URL` and `HIVE_METASTORE_URI` are configured and reachable, Parquet artifacts are replicated to WebHDFS and registered as Hive tables.
7. **Job Telemetry**: Every run records `input_row_count`, `output_row_count`, `rejected_row_count`, `duplicate_row_count`, `execution_mode`, timestamps, and stage-by-stage logs in MySQL `processing_jobs` and `processing_logs`.
