# PORTPULSE — Global Port Congestion and Shipping Network Analytics

**Tagline:** *Global Maritime Intelligence and Port Analytics.*

PortPulse is an MCA-level Big Data Analytics web application built with **Flask**, **MySQL 8.0**, **Apache Spark (PySpark & Spark SQL)**, **Parquet**, **Bootstrap 5**, **Chart.js**, **Leaflet.js**, and **DataTables**. It collects, validates, processes, and visualizes real-world maritime data from **IMF PortWatch**, **World Bank CPPI**, and **UNCTAD LSCI** without machine learning or forecasting algorithms.

---

## Windows Setup & Execution Guide

### 1. Prerequisites
- **Python 3.11+** (verified with Python 3.13)
- **Java JDK 17+** (`JAVA_HOME` configured for PySpark)
- **MySQL Server 8.0** running on `127.0.0.1:3306`

### 2. Create & Activate Python Virtual Environment
```powershell
python -m venv venv
.\venv\Scripts\Activate.ps1
pip install -r requirements.txt
```

### 3. Configure MySQL & Environment Variables
Create `.env` from `.env.example`:
```powershell
Copy-Item .env.example .env
```
Edit `.env` and set your `MYSQL_PASSWORD`. Create the `portpulse` database (or let `app.py` apply `sql/schema.sql` automatically):
```sql
CREATE DATABASE IF NOT EXISTS portpulse CHARACTER SET utf8mb4 COLLATE utf8mb4_unicode_ci;
```

### 4. Collect Real-World Maritime Datasets & Run PySpark Pipeline
Run the bootstrap script to download genuine datasets (>20,000 combined records) into `datasets/raw/` and execute the PySpark Parquet pipeline:
```powershell
python -m bigdata.ingestion.bootstrap_real_data
```

### 5. Start PortPulse
```powershell
python app.py
```
Open in your browser: **http://127.0.0.1:2000/**

Default credentials created on first startup:
- **Admin:** `admin` / `Admin@PortPulse2026`
- **Analyst:** `analyst` / `Analyst@PortPulse2026`

---

## Optional Hadoop / HDFS / Spark Cluster Mode
By default, PortPulse runs in **Spark Local Mode** (`SPARK_MASTER=local[*]`) and stores Parquet outputs in `datasets/processed/`.
To run with Hadoop HDFS & Spark Cluster via Docker:
```powershell
cd infrastructure
docker compose up -d
```
Then update `.env`:
```env
SPARK_MASTER=spark://127.0.0.1:7077
HDFS_NAMENODE_URL=http://127.0.0.1:9870
HIVE_METASTORE_URI=thrift://127.0.0.1:9083
```
PortPulse checks real TCP/HTTP reachability for HDFS and Hive and never displays fabricated service statuses.

---

## Running Automated Tests
```powershell
pytest -v
```
