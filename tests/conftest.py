"""Shared pytest fixtures for PortPulse."""
import shutil
import tempfile
from pathlib import Path
import pytest
from app import create_app
from backend.authentication.auth import ensure_default_users
from backend.database import db


class TestConfig:
    TESTING = True
    SECRET_KEY = "test-secret"
    SQLALCHEMY_DATABASE_URI = "sqlite:///:memory:"
    SQLALCHEMY_TRACK_MODIFICATIONS = False
    SPARK_MASTER = "local[2]"
    SPARK_APP_NAME = "PortPulse-Test"
    SPARK_DRIVER_MEMORY = "1g"
    HADOOP_HOME = ""
    HDFS_NAMENODE_URL = ""
    HDFS_BASE_PATH = "/portpulse"
    HIVE_METASTORE_URI = ""
    HIVE_DATABASE = "portpulse_test"
    MAX_UPLOAD_MB = 20
    MAX_CONTENT_LENGTH = 20 * 1024 * 1024
    ALLOWED_EXTENSIONS = {"csv", "xlsx", "xls", "json", "geojson", "parquet"}


@pytest.fixture()
def test_app():
    tmp = Path(tempfile.mkdtemp(prefix="portpulse_test_"))
    TestConfig.DATASETS_DIR = tmp / "datasets"
    TestConfig.RAW_DATA_DIR = TestConfig.DATASETS_DIR / "raw"
    TestConfig.PROCESSED_DATA_DIR = TestConfig.DATASETS_DIR / "processed"
    TestConfig.SAMPLE_DATA_DIR = TestConfig.DATASETS_DIR / "sample"
    TestConfig.STORAGE_DIR = tmp / "storage"
    TestConfig.UPLOADS_DIR = TestConfig.STORAGE_DIR / "uploads"
    TestConfig.REPORTS_DIR = TestConfig.STORAGE_DIR / "reports"
    TestConfig.LOGS_DIR = TestConfig.STORAGE_DIR / "logs"

    for p in (
        TestConfig.RAW_DATA_DIR, TestConfig.PROCESSED_DATA_DIR, TestConfig.SAMPLE_DATA_DIR,
        TestConfig.UPLOADS_DIR, TestConfig.REPORTS_DIR, TestConfig.LOGS_DIR,
    ):
        p.mkdir(parents=True, exist_ok=True)

    app = create_app(TestConfig, init_db=False)
    with app.app_context():
        db.create_all()
        ensure_default_users()
        yield app
        db.session.remove()
        db.drop_all()
    shutil.rmtree(tmp, ignore_errors=True)


@pytest.fixture()
def client(test_app):
    return test_app.test_client()
