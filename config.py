"""PortPulse application configuration."""
import os
from pathlib import Path
from urllib.parse import quote_plus
from dotenv import load_dotenv

BASE_DIR = Path(__file__).resolve().parent
load_dotenv(BASE_DIR / ".env")


class Config:
    SECRET_KEY = os.getenv("SECRET_KEY", "portpulse-dev-secret-key-change-me")
    FLASK_ENV = os.getenv("FLASK_ENV", "development")
    HOST = os.getenv("HOST", "127.0.0.1")
    PORT = int(os.getenv("PORT", "2000"))

    # MySQL
    MYSQL_HOST = os.getenv("MYSQL_HOST", "127.0.0.1")
    MYSQL_PORT = int(os.getenv("MYSQL_PORT", "3306"))
    MYSQL_USER = os.getenv("MYSQL_USER", "root")
    MYSQL_PASSWORD = os.getenv("MYSQL_PASSWORD", "")
    MYSQL_DATABASE = os.getenv("MYSQL_DATABASE", "portpulse")

    SQLALCHEMY_DATABASE_URI = (
        f"mysql+pymysql://{quote_plus(MYSQL_USER)}:{quote_plus(MYSQL_PASSWORD)}"
        f"@{MYSQL_HOST}:{MYSQL_PORT}/{MYSQL_DATABASE}?charset=utf8mb4"
    )
    SQLALCHEMY_TRACK_MODIFICATIONS = False
    SQLALCHEMY_ENGINE_OPTIONS = {
        "pool_pre_ping": True,
        "pool_recycle": 1800,
    }

    # Big Data paths
    DATASETS_DIR = BASE_DIR / "datasets"
    RAW_DATA_DIR = DATASETS_DIR / "raw"
    PROCESSED_DATA_DIR = DATASETS_DIR / "processed"
    SAMPLE_DATA_DIR = DATASETS_DIR / "sample"

    STORAGE_DIR = BASE_DIR / "storage"
    UPLOADS_DIR = STORAGE_DIR / "uploads"
    REPORTS_DIR = STORAGE_DIR / "reports"
    LOGS_DIR = STORAGE_DIR / "logs"

    # Spark / Hadoop / Hive
    SPARK_MASTER = os.getenv("SPARK_MASTER", "local[*]")
    SPARK_APP_NAME = os.getenv("SPARK_APP_NAME", "PortPulse-Analytics-Engine")
    SPARK_DRIVER_MEMORY = os.getenv("SPARK_DRIVER_MEMORY", "2g")
    HADOOP_HOME = os.getenv("HADOOP_HOME", "").strip()
    HDFS_NAMENODE_URL = os.getenv("HDFS_NAMENODE_URL", "").strip()
    HDFS_BASE_PATH = os.getenv("HDFS_BASE_PATH", "/portpulse").strip()
    HIVE_METASTORE_URI = os.getenv("HIVE_METASTORE_URI", "").strip()
    HIVE_DATABASE = os.getenv("HIVE_DATABASE", "portpulse_analytics").strip()

    # Upload limits
    MAX_UPLOAD_MB = int(os.getenv("MAX_UPLOAD_MB", "100"))
    MAX_CONTENT_LENGTH = MAX_UPLOAD_MB * 1024 * 1024
    ALLOWED_EXTENSIONS = {"csv", "xlsx", "xls", "json", "geojson", "parquet"}

    # Session & CSRF settings
    SESSION_COOKIE_HTTPONLY = True
    SESSION_COOKIE_SAMESITE = "Lax"
    TEMPLATES_AUTO_RELOAD = True

    @classmethod
    def ensure_directories(cls):
        for folder in (
            cls.RAW_DATA_DIR,
            cls.PROCESSED_DATA_DIR,
            cls.SAMPLE_DATA_DIR,
            cls.UPLOADS_DIR,
            cls.REPORTS_DIR,
            cls.LOGS_DIR,
        ):
            folder.mkdir(parents=True, exist_ok=True)
