"""Shared utility helpers for PortPulse."""
import re
import uuid
from functools import wraps
from flask import jsonify, redirect, request, url_for
from flask_login import current_user
from werkzeug.utils import secure_filename
from backend.database import db
from backend.models import UserActivity


def generate_uid(prefix: str) -> str:
    return f"{prefix}-{uuid.uuid4().hex[:10]}"


def safe_upload_filename(filename: str) -> str:
    cleaned = secure_filename(filename or "dataset.csv")
    if not cleaned:
        cleaned = f"dataset_{uuid.uuid4().hex[:8]}.csv"
    return cleaned


def is_allowed_file(filename: str, allowed_extensions: set[str]) -> bool:
    if "." not in filename:
        return False
    ext = filename.rsplit(".", 1)[1].lower()
    return ext in allowed_extensions


def log_user_activity(action: str, resource_type: str | None = None, resource_id: str | None = None, details: str | None = None):
    """Persist user audit activity safely without interrupting main request flow."""
    try:
        uid = current_user.id if current_user and current_user.is_authenticated else None
        uname = current_user.username if current_user and current_user.is_authenticated else "anonymous"
        ip = request.headers.get("X-Forwarded-For", request.remote_addr) if request else None
        entry = UserActivity(
            user_id=uid,
            username=uname,
            action=action[:120],
            resource_type=resource_type,
            resource_id=str(resource_id) if resource_id is not None else None,
            details=details,
            ip_address=ip,
        )
        db.session.add(entry)
        db.session.commit()
    except Exception:
        db.session.rollback()


def admin_required(fn):
    """Require authenticated admin user for web or API routes."""
    @wraps(fn)
    def wrapper(*args, **kwargs):
        if not current_user.is_authenticated:
            if request.path.startswith("/api/"):
                return jsonify({"error": "Authentication required"}), 401
            return redirect(url_for("pages.login_page", next=request.path))
        if current_user.role != "admin":
            if request.path.startswith("/api/"):
                return jsonify({"error": "Administrator privileges required"}), 403
            return redirect(url_for("pages.dashboard_page"))
        return fn(*args, **kwargs)
    return wrapper


def api_login_required(fn):
    """Return clean 401 JSON for API routes when unauthenticated."""
    @wraps(fn)
    def wrapper(*args, **kwargs):
        if not current_user.is_authenticated:
            return jsonify({"error": "Authentication required"}), 401
        return fn(*args, **kwargs)
    return wrapper


def validate_email(email: str) -> bool:
    return bool(re.match(r"^[^@\s]+@[^@\s]+\.[^@\s]+$", (email or "").strip()))


def normalize_region_from_continent(continent: str | None) -> str:
    if not continent:
        return "Unclassified"
    c = continent.strip()
    mapping = {
        "AS": "Asia",
        "EU": "Europe",
        "NA": "North America",
        "SA": "South America",
        "AF": "Africa",
        "OC": "Oceania",
    }
    return mapping.get(c.upper(), c)
