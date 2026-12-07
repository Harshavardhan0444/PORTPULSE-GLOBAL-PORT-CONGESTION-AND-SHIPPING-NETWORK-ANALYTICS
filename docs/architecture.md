# PortPulse System Architecture

## Overview
PortPulse separates **operational metadata** (stored in MySQL 8.0) from **analytical maritime datasets** (stored as raw source files in `datasets/raw/` and columnar Snappy Parquet files in `datasets/processed/` or HDFS).

## Layers
1. **Presentation Layer (`frontend/`)**: Responsive Bootstrap 5 UI with Chart.js telemetry charts, Leaflet.js maritime port/chokepoint/network maps, and DataTables grids.
2. **Application & REST API Layer (`app.py`, `backend/`)**: Flask REST APIs with Werkzeug password hashing, Flask-Login session RBAC (`admin` / `analyst`), SQLAlchemy ORM, and ReportLab/OpenPyXL report generation.
3. **Big Data Ingestion & Processing Layer (`bigdata/`)**:
   - External collectors for IMF PortWatch ArcGIS FeatureServers, World Bank CPPI Excel Annex, and UNCTAD LSCI Data360 API.
   - Schema validation, missing/duplicate profiling, PySpark DataFrame cleaning & deduplication, and Spark SQL analytical integration.
   - Optional WebHDFS upload and Apache Hive metastore registration when cluster services are configured and reachable.
4. **Storage Layer (`sql/schema.sql`, `datasets/`)**:
   - MySQL tables: `users`, `datasets`, `dataset_sources`, `processing_jobs`, `processing_logs`, `port_reference`, `report_history`, `user_activity`, `system_config`.
   - File Data Lake: `datasets/raw/` (immutable source files + `.meta.json` provenance) and `datasets/processed/` (Snappy Parquet).
