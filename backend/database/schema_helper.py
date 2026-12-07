"""Database helper utilities for PortPulse."""
from pathlib import Path
import pymysql
from sqlalchemy import text
from backend.database import db


def ensure_mysql_schema(app) -> bool:
    """Create the portpulse database if missing and apply sql/schema.sql safely."""
    cfg = app.config
    conn = pymysql.connect(
        host=cfg["MYSQL_HOST"],
        port=cfg["MYSQL_PORT"],
        user=cfg["MYSQL_USER"],
        password=cfg["MYSQL_PASSWORD"],
        charset="utf8mb4",
        autocommit=True,
    )
    try:
        schema_path = Path(app.root_path) / "sql" / "schema.sql"
        sql_text = schema_path.read_text(encoding="utf-8")
        statements = []
        buf = []
        for line in sql_text.splitlines():
            stripped = line.strip()
            if not stripped or stripped.startswith("--"):
                continue
            buf.append(line)
            if stripped.endswith(";"):
                statements.append("\n".join(buf))
                buf = []
        with conn.cursor() as cur:
            for stmt in statements:
                cur.execute(stmt)
        return True
    finally:
        conn.close()


def check_mysql_health() -> tuple[bool, str]:
    """Return real MySQL connectivity status."""
    try:
        db.session.execute(text("SELECT 1"))
        return True, "MySQL 8.0 Connected"
    except Exception as exc:
        return False, f"MySQL Error: {exc}"
