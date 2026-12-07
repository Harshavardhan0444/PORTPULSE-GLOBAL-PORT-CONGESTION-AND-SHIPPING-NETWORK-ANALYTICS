-- PortPulse - Global Port Congestion and Shipping Network Analytics
-- MySQL 8.0 Database Schema
-- Large raw and processed datasets reside in the file-based data lake / HDFS (Parquet),
-- while MySQL stores operational metadata, reference ports, jobs, logs, users, and audit trails.

CREATE DATABASE IF NOT EXISTS portpulse
  CHARACTER SET utf8mb4
  COLLATE utf8mb4_unicode_ci;

USE portpulse;

-- 1. Users table (Authentication & RBAC)
CREATE TABLE IF NOT EXISTS users (
    id INT AUTO_INCREMENT PRIMARY KEY,
    username VARCHAR(64) NOT NULL UNIQUE,
    email VARCHAR(160) NOT NULL UNIQUE,
    full_name VARCHAR(120) NOT NULL,
    organization VARCHAR(160) DEFAULT NULL,
    password_hash VARCHAR(255) NOT NULL,
    role ENUM('admin', 'analyst') NOT NULL DEFAULT 'analyst',
    is_active TINYINT(1) NOT NULL DEFAULT 1,
    reset_token VARCHAR(128) DEFAULT NULL,
    reset_token_expires DATETIME DEFAULT NULL,
    last_login DATETIME DEFAULT NULL,
    created_at DATETIME NOT NULL DEFAULT CURRENT_TIMESTAMP,
    updated_at DATETIME NOT NULL DEFAULT CURRENT_TIMESTAMP ON UPDATE CURRENT_TIMESTAMP,
    INDEX idx_users_role (role),
    INDEX idx_users_email (email)
) ENGINE=InnoDB;

-- 2. Dataset Sources (External data providers and provenance metadata)
CREATE TABLE IF NOT EXISTS dataset_sources (
    id INT AUTO_INCREMENT PRIMARY KEY,
    source_code VARCHAR(64) NOT NULL UNIQUE,
    source_name VARCHAR(160) NOT NULL,
    provider VARCHAR(160) NOT NULL,
    official_url VARCHAR(500) NOT NULL,
    api_endpoint VARCHAR(500) DEFAULT NULL,
    category ENUM(
        'daily_port_activity',
        'port_performance',
        'chokepoint_activity',
        'shipping_connectivity',
        'port_reference',
        'geographic_port_location'
    ) NOT NULL,
    license_info VARCHAR(500) DEFAULT NULL,
    units_description VARCHAR(500) DEFAULT NULL,
    field_mapping_json JSON DEFAULT NULL,
    is_enabled TINYINT(1) NOT NULL DEFAULT 1,
    last_synced_at DATETIME DEFAULT NULL,
    created_at DATETIME NOT NULL DEFAULT CURRENT_TIMESTAMP,
    updated_at DATETIME NOT NULL DEFAULT CURRENT_TIMESTAMP ON UPDATE CURRENT_TIMESTAMP,
    INDEX idx_sources_category (category)
) ENGINE=InnoDB;

-- 3. Datasets (Imported raw & uploaded dataset registry)
CREATE TABLE IF NOT EXISTS datasets (
    id INT AUTO_INCREMENT PRIMARY KEY,
    dataset_uid VARCHAR(64) NOT NULL UNIQUE,
    name VARCHAR(200) NOT NULL,
    category ENUM(
        'daily_port_activity',
        'port_performance',
        'chokepoint_activity',
        'shipping_connectivity',
        'port_reference',
        'geographic_port_location',
        'maritime_connections',
        'other'
    ) NOT NULL DEFAULT 'other',
    source_id INT DEFAULT NULL,
    source_label VARCHAR(200) NOT NULL,
    original_filename VARCHAR(255) NOT NULL,
    stored_raw_path VARCHAR(500) NOT NULL,
    processed_parquet_path VARCHAR(500) DEFAULT NULL,
    file_format VARCHAR(20) NOT NULL,
    file_size_bytes BIGINT NOT NULL DEFAULT 0,
    row_count INT NOT NULL DEFAULT 0,
    column_count INT NOT NULL DEFAULT 0,
    missing_value_count INT NOT NULL DEFAULT 0,
    duplicate_row_count INT NOT NULL DEFAULT 0,
    schema_json JSON DEFAULT NULL,
    quality_summary_json JSON DEFAULT NULL,
    date_coverage_start DATE DEFAULT NULL,
    date_coverage_end DATE DEFAULT NULL,
    license_notes VARCHAR(500) DEFAULT NULL,
    is_synthetic TINYINT(1) NOT NULL DEFAULT 0,
    status ENUM('raw', 'validated', 'processing', 'processed', 'failed') NOT NULL DEFAULT 'raw',
    uploaded_by INT DEFAULT NULL,
    imported_at DATETIME NOT NULL DEFAULT CURRENT_TIMESTAMP,
    updated_at DATETIME NOT NULL DEFAULT CURRENT_TIMESTAMP ON UPDATE CURRENT_TIMESTAMP,
    CONSTRAINT fk_datasets_source FOREIGN KEY (source_id) REFERENCES dataset_sources(id) ON DELETE SET NULL,
    CONSTRAINT fk_datasets_user FOREIGN KEY (uploaded_by) REFERENCES users(id) ON DELETE SET NULL,
    INDEX idx_datasets_category (category),
    INDEX idx_datasets_status (status),
    INDEX idx_datasets_synthetic (is_synthetic)
) ENGINE=InnoDB;

-- 4. Processing Jobs (Big Data PySpark / Spark SQL / HDFS / Hive execution records)
CREATE TABLE IF NOT EXISTS processing_jobs (
    id INT AUTO_INCREMENT PRIMARY KEY,
    job_uid VARCHAR(64) NOT NULL UNIQUE,
    dataset_id INT DEFAULT NULL,
    dataset_name VARCHAR(200) NOT NULL,
    job_type ENUM('ingest_clean', 'full_analytics', 'chokepoint_pipeline', 'network_pipeline', 'performance_pipeline') NOT NULL DEFAULT 'full_analytics',
    execution_mode VARCHAR(80) NOT NULL,
    spark_master VARCHAR(120) NOT NULL,
    hdfs_enabled TINYINT(1) NOT NULL DEFAULT 0,
    hive_enabled TINYINT(1) NOT NULL DEFAULT 0,
    status ENUM('queued', 'running', 'completed', 'failed') NOT NULL DEFAULT 'queued',
    input_row_count INT NOT NULL DEFAULT 0,
    output_row_count INT NOT NULL DEFAULT 0,
    rejected_row_count INT NOT NULL DEFAULT 0,
    duplicate_row_count INT NOT NULL DEFAULT 0,
    output_parquet_path VARCHAR(500) DEFAULT NULL,
    error_message TEXT DEFAULT NULL,
    metrics_json JSON DEFAULT NULL,
    started_by INT DEFAULT NULL,
    started_at DATETIME NOT NULL DEFAULT CURRENT_TIMESTAMP,
    completed_at DATETIME DEFAULT NULL,
    CONSTRAINT fk_jobs_dataset FOREIGN KEY (dataset_id) REFERENCES datasets(id) ON DELETE SET NULL,
    CONSTRAINT fk_jobs_user FOREIGN KEY (started_by) REFERENCES users(id) ON DELETE SET NULL,
    INDEX idx_jobs_status (status),
    INDEX idx_jobs_started_at (started_at)
) ENGINE=InnoDB;

-- 5. Processing Logs (Step-by-step Spark & validation log lines)
CREATE TABLE IF NOT EXISTS processing_logs (
    id BIGINT AUTO_INCREMENT PRIMARY KEY,
    job_id INT NOT NULL,
    level ENUM('INFO', 'WARNING', 'ERROR') NOT NULL DEFAULT 'INFO',
    stage VARCHAR(80) NOT NULL,
    message TEXT NOT NULL,
    logged_at DATETIME NOT NULL DEFAULT CURRENT_TIMESTAMP,
    CONSTRAINT fk_logs_job FOREIGN KEY (job_id) REFERENCES processing_jobs(id) ON DELETE CASCADE,
    INDEX idx_logs_job_level (job_id, level)
) ENGINE=InnoDB;

-- 6. Port Reference (Verified ports & chokepoints geographic & metadata catalog)
CREATE TABLE IF NOT EXISTS port_reference (
    id INT AUTO_INCREMENT PRIMARY KEY,
    port_id VARCHAR(64) NOT NULL UNIQUE,
    port_name VARCHAR(160) NOT NULL,
    full_name VARCHAR(220) DEFAULT NULL,
    entity_type ENUM('port', 'chokepoint') NOT NULL DEFAULT 'port',
    country VARCHAR(120) DEFAULT NULL,
    iso3 VARCHAR(10) DEFAULT NULL,
    continent VARCHAR(80) DEFAULT NULL,
    region VARCHAR(100) DEFAULT NULL,
    locode VARCHAR(20) DEFAULT NULL,
    latitude DECIMAL(10, 6) DEFAULT NULL,
    longitude DECIMAL(10, 6) DEFAULT NULL,
    vessel_count_total INT DEFAULT NULL,
    industry_top1 VARCHAR(120) DEFAULT NULL,
    industry_top2 VARCHAR(120) DEFAULT NULL,
    industry_top3 VARCHAR(120) DEFAULT NULL,
    share_country_import DECIMAL(8, 4) DEFAULT NULL,
    share_country_export DECIMAL(8, 4) DEFAULT NULL,
    source_name VARCHAR(160) NOT NULL DEFAULT 'IMF PortWatch',
    updated_at DATETIME NOT NULL DEFAULT CURRENT_TIMESTAMP ON UPDATE CURRENT_TIMESTAMP,
    INDEX idx_port_ref_type (entity_type),
    INDEX idx_port_ref_country (country),
    INDEX idx_port_ref_continent (continent),
    INDEX idx_port_ref_name (port_name)
) ENGINE=InnoDB;

-- 7. Report History (Generated PDF / CSV / Excel maritime intelligence reports)
CREATE TABLE IF NOT EXISTS report_history (
    id INT AUTO_INCREMENT PRIMARY KEY,
    report_uid VARCHAR(64) NOT NULL UNIQUE,
    title VARCHAR(200) NOT NULL,
    report_type VARCHAR(80) NOT NULL,
    export_format ENUM('pdf', 'csv', 'xlsx') NOT NULL,
    filters_json JSON DEFAULT NULL,
    data_source_summary VARCHAR(300) DEFAULT NULL,
    record_count INT NOT NULL DEFAULT 0,
    file_path VARCHAR(500) NOT NULL,
    file_size_bytes BIGINT NOT NULL DEFAULT 0,
    generated_by INT DEFAULT NULL,
    generated_at DATETIME NOT NULL DEFAULT CURRENT_TIMESTAMP,
    CONSTRAINT fk_reports_user FOREIGN KEY (generated_by) REFERENCES users(id) ON DELETE SET NULL,
    INDEX idx_reports_type (report_type),
    INDEX idx_reports_generated_at (generated_at)
) ENGINE=InnoDB;

-- 8. User Activity (Audit trail for security & admin monitoring)
CREATE TABLE IF NOT EXISTS user_activity (
    id BIGINT AUTO_INCREMENT PRIMARY KEY,
    user_id INT DEFAULT NULL,
    username VARCHAR(64) DEFAULT NULL,
    action VARCHAR(120) NOT NULL,
    resource_type VARCHAR(80) DEFAULT NULL,
    resource_id VARCHAR(80) DEFAULT NULL,
    details TEXT DEFAULT NULL,
    ip_address VARCHAR(64) DEFAULT NULL,
    created_at DATETIME NOT NULL DEFAULT CURRENT_TIMESTAMP,
    CONSTRAINT fk_activity_user FOREIGN KEY (user_id) REFERENCES users(id) ON DELETE SET NULL,
    INDEX idx_activity_created (created_at),
    INDEX idx_activity_user (user_id)
) ENGINE=InnoDB;

-- 9. System Config (Runtime Big Data & application configuration)
CREATE TABLE IF NOT EXISTS system_config (
    id INT AUTO_INCREMENT PRIMARY KEY,
    config_key VARCHAR(100) NOT NULL UNIQUE,
    config_value VARCHAR(500) NOT NULL,
    description VARCHAR(300) DEFAULT NULL,
    is_secret TINYINT(1) NOT NULL DEFAULT 0,
    updated_by INT DEFAULT NULL,
    updated_at DATETIME NOT NULL DEFAULT CURRENT_TIMESTAMP ON UPDATE CURRENT_TIMESTAMP,
    CONSTRAINT fk_config_user FOREIGN KEY (updated_by) REFERENCES users(id) ON DELETE SET NULL
) ENGINE=InnoDB;

-- Seed initial dataset source configurations (using official verified endpoints)
INSERT INTO dataset_sources (
    source_code, source_name, provider, official_url, api_endpoint, category, license_info, units_description
) VALUES
(
    'imf_portwatch_daily_ports',
    'IMF PortWatch - Daily Port Activity & Trade Estimates',
    'International Monetary Fund (IMF) & University of Oxford',
    'https://portwatch.imf.org/',
    'https://services9.arcgis.com/weJ1QsnbMYJlCHdG/ArcGIS/rest/services/Daily_Ports_Data/FeatureServer/0/query',
    'daily_port_activity',
    'IMF PortWatch Open Data Terms (Attribution required; estimates derived from AIS satellite tracking)',
    'portcalls (count of vessel calls/day), import & export (metric tons estimate)'
),
(
    'imf_portwatch_ports_ref',
    'IMF PortWatch - Global Ports Database',
    'International Monetary Fund (IMF)',
    'https://portwatch.imf.org/',
    'https://services9.arcgis.com/weJ1QsnbMYJlCHdG/ArcGIS/rest/services/PortWatch_ports_database/FeatureServer/0/query',
    'port_reference',
    'IMF PortWatch Open Data Terms',
    'lat/lon (WGS84 decimal degrees), vessel_count (annual baseline calls), share_country_maritime_* (ratio)'
),
(
    'imf_portwatch_daily_chokepoints',
    'IMF PortWatch - Daily Chokepoint Transit Calls',
    'International Monetary Fund (IMF)',
    'https://portwatch.imf.org/',
    'https://services9.arcgis.com/weJ1QsnbMYJlCHdG/ArcGIS/rest/services/Daily_Chokepoints_Data/FeatureServer/0/query',
    'chokepoint_activity',
    'IMF PortWatch Open Data Terms',
    'n_* (daily vessel transits), capacity_* (deadweight / vessel capacity metric tons estimate)'
),
(
    'imf_portwatch_chokepoints_ref',
    'IMF PortWatch - Maritime Chokepoints Database',
    'International Monetary Fund (IMF)',
    'https://portwatch.imf.org/',
    'https://services9.arcgis.com/weJ1QsnbMYJlCHdG/ArcGIS/rest/services/PortWatch_chokepoints_database/FeatureServer/0/query',
    'geographic_port_location',
    'IMF PortWatch Open Data Terms',
    'lat/lon (WGS84 decimal degrees)'
),
(
    'imf_portwatch_maritime_connections',
    'IMF PortWatch - Global Maritime Port Connections',
    'International Monetary Fund (IMF)',
    'https://portwatch.imf.org/',
    'https://services9.arcgis.com/weJ1QsnbMYJlCHdG/ArcGIS/rest/services/Spillover_Simulator_Maritime_Connections/FeatureServer/0/query',
    'shipping_connectivity',
    'IMF PortWatch Open Data Terms',
    'distance (km/nm), transit_days (days)'
),
(
    'worldbank_cppi_performance',
    'World Bank - Container Port Performance Index (CPPI)',
    'World Bank & S&P Global Market Intelligence',
    'https://www.worldbank.org/en/topic/transport/publication/cppi',
    'https://openknowledge.worldbank.org/bitstreams/9cf20807-7dcd-4de7-9de2-fdb2d0589a73/download',
    'port_performance',
    'CC BY 4.0 (World Bank Open Data)',
    'CPPI score (index points), rank (integer position), vessel time in port'
),
(
    'unctad_lsci_connectivity',
    'UNCTAD - Liner Shipping Connectivity Index (LSCI)',
    'UN Trade and Development (UNCTAD) via World Bank Data360 / Open Data',
    'https://unctadstat.unctad.org/',
    'https://data360api.worldbank.org/data360/data?DATABASE_ID=UNCTAD_LSC',
    'shipping_connectivity',
    'UNCTAD Open Data / CC BY 3.0 IGO',
    'LSCI index (Average Q1 2023 = 100 or 2004 max = 100 depending on series)'
)
ON DUPLICATE KEY UPDATE
    official_url = VALUES(official_url),
    api_endpoint = VALUES(api_endpoint),
    units_description = VALUES(units_description);

-- Seed non-secret system config defaults
INSERT INTO system_config (config_key, config_value, description, is_secret) VALUES
('spark_master', 'local[*]', 'Apache Spark execution master URI', 0),
('hdfs_namenode_url', '', 'Optional HDFS NameNode URL (blank when using local file data lake)', 0),
('hive_metastore_uri', '', 'Optional Apache Hive Metastore Thrift URI', 0),
('pressure_threshold_low', '80', 'Port Activity Pressure Index lower threshold (project-defined)', 0),
('pressure_threshold_high', '120', 'Port Activity Pressure Index upper threshold (project-defined)', 0),
('max_upload_mb', '100', 'Maximum allowed dataset upload size in MB', 0)
ON DUPLICATE KEY UPDATE config_value = VALUES(config_value);
