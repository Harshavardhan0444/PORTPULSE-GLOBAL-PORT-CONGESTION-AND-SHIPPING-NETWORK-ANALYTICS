"""SQLAlchemy ORM models mapping all 9 MySQL tables."""
from datetime import datetime, timezone
from flask_login import UserMixin
from backend.database import db


def utcnow():
    return datetime.now(timezone.utc).replace(tzinfo=None)


class User(UserMixin, db.Model):
    __tablename__ = "users"

    id = db.Column(db.Integer, primary_key=True)
    username = db.Column(db.String(64), unique=True, nullable=False)
    email = db.Column(db.String(160), unique=True, nullable=False)
    full_name = db.Column(db.String(120), nullable=False)
    organization = db.Column(db.String(160))
    password_hash = db.Column(db.String(255), nullable=False)
    role = db.Column(db.Enum("admin", "analyst", name="user_roles"), nullable=False, default="analyst")
    is_active = db.Column(db.Boolean, nullable=False, default=True)
    reset_token = db.Column(db.String(128))
    reset_token_expires = db.Column(db.DateTime)
    last_login = db.Column(db.DateTime)
    created_at = db.Column(db.DateTime, nullable=False, default=utcnow)
    updated_at = db.Column(db.DateTime, nullable=False, default=utcnow, onupdate=utcnow)

    def to_dict(self):
        return {
            "id": self.id,
            "username": self.username,
            "email": self.email,
            "full_name": self.full_name,
            "organization": self.organization,
            "role": self.role,
            "is_active": bool(self.is_active),
            "last_login": self.last_login.isoformat() if self.last_login else None,
            "created_at": self.created_at.isoformat() if self.created_at else None,
        }


class DatasetSource(db.Model):
    __tablename__ = "dataset_sources"

    id = db.Column(db.Integer, primary_key=True)
    source_code = db.Column(db.String(64), unique=True, nullable=False)
    source_name = db.Column(db.String(160), nullable=False)
    provider = db.Column(db.String(160), nullable=False)
    official_url = db.Column(db.String(500), nullable=False)
    api_endpoint = db.Column(db.String(500))
    category = db.Column(
        db.Enum(
            "daily_port_activity",
            "port_performance",
            "chokepoint_activity",
            "shipping_connectivity",
            "port_reference",
            "geographic_port_location",
            name="source_categories",
        ),
        nullable=False,
    )
    license_info = db.Column(db.String(500))
    units_description = db.Column(db.String(500))
    field_mapping_json = db.Column(db.JSON)
    is_enabled = db.Column(db.Boolean, nullable=False, default=True)
    last_synced_at = db.Column(db.DateTime)
    created_at = db.Column(db.DateTime, nullable=False, default=utcnow)
    updated_at = db.Column(db.DateTime, nullable=False, default=utcnow, onupdate=utcnow)

    def to_dict(self):
        return {
            "id": self.id,
            "source_code": self.source_code,
            "source_name": self.source_name,
            "provider": self.provider,
            "official_url": self.official_url,
            "api_endpoint": self.api_endpoint,
            "category": self.category,
            "license_info": self.license_info,
            "units_description": self.units_description,
            "is_enabled": bool(self.is_enabled),
            "last_synced_at": self.last_synced_at.isoformat() if self.last_synced_at else None,
        }


class Dataset(db.Model):
    __tablename__ = "datasets"

    id = db.Column(db.Integer, primary_key=True)
    dataset_uid = db.Column(db.String(64), unique=True, nullable=False)
    name = db.Column(db.String(200), nullable=False)
    category = db.Column(
        db.Enum(
            "daily_port_activity",
            "port_performance",
            "chokepoint_activity",
            "shipping_connectivity",
            "port_reference",
            "geographic_port_location",
            "maritime_connections",
            "other",
            name="dataset_categories",
        ),
        nullable=False,
        default="other",
    )
    source_id = db.Column(db.Integer, db.ForeignKey("dataset_sources.id", ondelete="SET NULL"))
    source_label = db.Column(db.String(200), nullable=False)
    original_filename = db.Column(db.String(255), nullable=False)
    stored_raw_path = db.Column(db.String(500), nullable=False)
    processed_parquet_path = db.Column(db.String(500))
    file_format = db.Column(db.String(20), nullable=False)
    file_size_bytes = db.Column(db.BigInteger, nullable=False, default=0)
    row_count = db.Column(db.Integer, nullable=False, default=0)
    column_count = db.Column(db.Integer, nullable=False, default=0)
    missing_value_count = db.Column(db.Integer, nullable=False, default=0)
    duplicate_row_count = db.Column(db.Integer, nullable=False, default=0)
    schema_json = db.Column(db.JSON)
    quality_summary_json = db.Column(db.JSON)
    date_coverage_start = db.Column(db.Date)
    date_coverage_end = db.Column(db.Date)
    license_notes = db.Column(db.String(500))
    is_synthetic = db.Column(db.Boolean, nullable=False, default=False)
    status = db.Column(
        db.Enum("raw", "validated", "processing", "processed", "failed", name="dataset_status"),
        nullable=False,
        default="raw",
    )
    uploaded_by = db.Column(db.Integer, db.ForeignKey("users.id", ondelete="SET NULL"))
    imported_at = db.Column(db.DateTime, nullable=False, default=utcnow)
    updated_at = db.Column(db.DateTime, nullable=False, default=utcnow, onupdate=utcnow)

    def to_dict(self):
        return {
            "id": self.id,
            "dataset_uid": self.dataset_uid,
            "name": self.name,
            "category": self.category,
            "source_id": self.source_id,
            "source_label": self.source_label,
            "original_filename": self.original_filename,
            "stored_raw_path": self.stored_raw_path,
            "processed_parquet_path": self.processed_parquet_path,
            "file_format": self.file_format,
            "file_size_bytes": self.file_size_bytes,
            "row_count": self.row_count,
            "column_count": self.column_count,
            "missing_value_count": self.missing_value_count,
            "duplicate_row_count": self.duplicate_row_count,
            "schema_json": self.schema_json,
            "quality_summary_json": self.quality_summary_json,
            "date_coverage_start": self.date_coverage_start.isoformat() if self.date_coverage_start else None,
            "date_coverage_end": self.date_coverage_end.isoformat() if self.date_coverage_end else None,
            "license_notes": self.license_notes,
            "is_synthetic": bool(self.is_synthetic),
            "status": self.status,
            "uploaded_by": self.uploaded_by,
            "imported_at": self.imported_at.isoformat() if self.imported_at else None,
        }


class ProcessingJob(db.Model):
    __tablename__ = "processing_jobs"

    id = db.Column(db.Integer, primary_key=True)
    job_uid = db.Column(db.String(64), unique=True, nullable=False)
    dataset_id = db.Column(db.Integer, db.ForeignKey("datasets.id", ondelete="SET NULL"))
    dataset_name = db.Column(db.String(200), nullable=False)
    job_type = db.Column(
        db.Enum(
            "ingest_clean",
            "full_analytics",
            "chokepoint_pipeline",
            "network_pipeline",
            "performance_pipeline",
            name="job_types",
        ),
        nullable=False,
        default="full_analytics",
    )
    execution_mode = db.Column(db.String(80), nullable=False)
    spark_master = db.Column(db.String(120), nullable=False)
    hdfs_enabled = db.Column(db.Boolean, nullable=False, default=False)
    hive_enabled = db.Column(db.Boolean, nullable=False, default=False)
    status = db.Column(
        db.Enum("queued", "running", "completed", "failed", name="job_status"),
        nullable=False,
        default="queued",
    )
    input_row_count = db.Column(db.Integer, nullable=False, default=0)
    output_row_count = db.Column(db.Integer, nullable=False, default=0)
    rejected_row_count = db.Column(db.Integer, nullable=False, default=0)
    duplicate_row_count = db.Column(db.Integer, nullable=False, default=0)
    output_parquet_path = db.Column(db.String(500))
    error_message = db.Column(db.Text)
    metrics_json = db.Column(db.JSON)
    started_by = db.Column(db.Integer, db.ForeignKey("users.id", ondelete="SET NULL"))
    started_at = db.Column(db.DateTime, nullable=False, default=utcnow)
    completed_at = db.Column(db.DateTime)

    def to_dict(self):
        return {
            "id": self.id,
            "job_uid": self.job_uid,
            "dataset_id": self.dataset_id,
            "dataset_name": self.dataset_name,
            "job_type": self.job_type,
            "execution_mode": self.execution_mode,
            "spark_master": self.spark_master,
            "hdfs_enabled": bool(self.hdfs_enabled),
            "hive_enabled": bool(self.hive_enabled),
            "status": self.status,
            "input_row_count": self.input_row_count,
            "output_row_count": self.output_row_count,
            "rejected_row_count": self.rejected_row_count,
            "duplicate_row_count": self.duplicate_row_count,
            "output_parquet_path": self.output_parquet_path,
            "error_message": self.error_message,
            "metrics_json": self.metrics_json,
            "started_at": self.started_at.isoformat() if self.started_at else None,
            "completed_at": self.completed_at.isoformat() if self.completed_at else None,
        }


class ProcessingLog(db.Model):
    __tablename__ = "processing_logs"

    id = db.Column(db.BigInteger().with_variant(db.Integer, "sqlite"), primary_key=True)
    job_id = db.Column(db.Integer, db.ForeignKey("processing_jobs.id", ondelete="CASCADE"), nullable=False)
    level = db.Column(db.Enum("INFO", "WARNING", "ERROR", name="log_levels"), nullable=False, default="INFO")
    stage = db.Column(db.String(80), nullable=False)
    message = db.Column(db.Text, nullable=False)
    logged_at = db.Column(db.DateTime, nullable=False, default=utcnow)

    def to_dict(self):
        return {
            "id": self.id,
            "job_id": self.job_id,
            "level": self.level,
            "stage": self.stage,
            "message": self.message,
            "logged_at": self.logged_at.isoformat() if self.logged_at else None,
        }


class PortReference(db.Model):
    __tablename__ = "port_reference"

    id = db.Column(db.Integer, primary_key=True)
    port_id = db.Column(db.String(64), unique=True, nullable=False)
    port_name = db.Column(db.String(160), nullable=False)
    full_name = db.Column(db.String(220))
    entity_type = db.Column(db.Enum("port", "chokepoint", name="entity_types"), nullable=False, default="port")
    country = db.Column(db.String(120))
    iso3 = db.Column(db.String(10))
    continent = db.Column(db.String(80))
    region = db.Column(db.String(100))
    locode = db.Column(db.String(20))
    latitude = db.Column(db.Numeric(10, 6))
    longitude = db.Column(db.Numeric(10, 6))
    vessel_count_total = db.Column(db.Integer)
    industry_top1 = db.Column(db.String(120))
    industry_top2 = db.Column(db.String(120))
    industry_top3 = db.Column(db.String(120))
    share_country_import = db.Column(db.Numeric(8, 4))
    share_country_export = db.Column(db.Numeric(8, 4))
    source_name = db.Column(db.String(160), nullable=False, default="IMF PortWatch")
    updated_at = db.Column(db.DateTime, nullable=False, default=utcnow, onupdate=utcnow)

    def to_dict(self):
        return {
            "id": self.id,
            "port_id": self.port_id,
            "port_name": self.port_name,
            "full_name": self.full_name,
            "entity_type": self.entity_type,
            "country": self.country,
            "iso3": self.iso3,
            "continent": self.continent,
            "region": self.region or self.continent,
            "locode": self.locode,
            "latitude": float(self.latitude) if self.latitude is not None else None,
            "longitude": float(self.longitude) if self.longitude is not None else None,
            "vessel_count_total": self.vessel_count_total,
            "industry_top1": self.industry_top1,
            "industry_top2": self.industry_top2,
            "industry_top3": self.industry_top3,
            "share_country_import": float(self.share_country_import) if self.share_country_import is not None else None,
            "share_country_export": float(self.share_country_export) if self.share_country_export is not None else None,
            "source_name": self.source_name,
        }


class ReportHistory(db.Model):
    __tablename__ = "report_history"

    id = db.Column(db.Integer, primary_key=True)
    report_uid = db.Column(db.String(64), unique=True, nullable=False)
    title = db.Column(db.String(200), nullable=False)
    report_type = db.Column(db.String(80), nullable=False)
    export_format = db.Column(db.Enum("pdf", "csv", "xlsx", name="report_formats"), nullable=False)
    filters_json = db.Column(db.JSON)
    data_source_summary = db.Column(db.String(300))
    record_count = db.Column(db.Integer, nullable=False, default=0)
    file_path = db.Column(db.String(500), nullable=False)
    file_size_bytes = db.Column(db.BigInteger, nullable=False, default=0)
    generated_by = db.Column(db.Integer, db.ForeignKey("users.id", ondelete="SET NULL"))
    generated_at = db.Column(db.DateTime, nullable=False, default=utcnow)

    def to_dict(self):
        return {
            "id": self.id,
            "report_uid": self.report_uid,
            "title": self.title,
            "report_type": self.report_type,
            "export_format": self.export_format,
            "filters_json": self.filters_json,
            "data_source_summary": self.data_source_summary,
            "record_count": self.record_count,
            "file_size_bytes": self.file_size_bytes,
            "generated_at": self.generated_at.isoformat() if self.generated_at else None,
        }


class UserActivity(db.Model):
    __tablename__ = "user_activity"

    id = db.Column(db.BigInteger().with_variant(db.Integer, "sqlite"), primary_key=True)
    user_id = db.Column(db.Integer, db.ForeignKey("users.id", ondelete="SET NULL"))
    username = db.Column(db.String(64))
    action = db.Column(db.String(120), nullable=False)
    resource_type = db.Column(db.String(80))
    resource_id = db.Column(db.String(80))
    details = db.Column(db.Text)
    ip_address = db.Column(db.String(64))
    created_at = db.Column(db.DateTime, nullable=False, default=utcnow)

    def to_dict(self):
        return {
            "id": self.id,
            "user_id": self.user_id,
            "username": self.username,
            "action": self.action,
            "resource_type": self.resource_type,
            "resource_id": self.resource_id,
            "details": self.details,
            "ip_address": self.ip_address,
            "created_at": self.created_at.isoformat() if self.created_at else None,
        }


class SystemConfig(db.Model):
    __tablename__ = "system_config"

    id = db.Column(db.Integer, primary_key=True)
    config_key = db.Column(db.String(100), unique=True, nullable=False)
    config_value = db.Column(db.String(500), nullable=False)
    description = db.Column(db.String(300))
    is_secret = db.Column(db.Boolean, nullable=False, default=False)
    updated_by = db.Column(db.Integer, db.ForeignKey("users.id", ondelete="SET NULL"))
    updated_at = db.Column(db.DateTime, nullable=False, default=utcnow, onupdate=utcnow)

    def to_dict(self):
        return {
            "config_key": self.config_key,
            "config_value": "***" if self.is_secret else self.config_value,
            "description": self.description,
            "updated_at": self.updated_at.isoformat() if self.updated_at else None,
        }
