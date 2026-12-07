"""Admin Control Centre REST API routes."""
from flask import Blueprint, current_app, jsonify, request
from flask_login import current_user
from backend.database import db
from backend.database.schema_helper import check_mysql_health
from backend.models import Dataset, DatasetSource, ProcessingJob, ProcessingLog, SystemConfig, User, UserActivity
from backend.utilities.helpers import admin_required, log_user_activity
from bigdata.spark_jobs.spark_manager import get_spark_environment_info

admin_bp = Blueprint("admin_api", __name__, url_prefix="/api/admin")


@admin_bp.route("/users", methods=["GET"])
@admin_required
def admin_list_users():
    users = User.query.order_by(User.created_at.desc()).all()
    return jsonify({"users": [u.to_dict() for u in users]})


@admin_bp.route("/users/<int:user_id>", methods=["PATCH"])
@admin_required
def admin_update_user(user_id: int):
    user = db.session.get(User, user_id)
    if not user:
        return jsonify({"error": "User not found"}), 404
    data = request.get_json(silent=True) or {}
    if "role" in data and data["role"] in ("admin", "analyst"):
        if user.id == current_user.id and data["role"] != "admin":
            return jsonify({"error": "You cannot remove your own administrator role."}), 400
        user.role = data["role"]
    if "is_active" in data:
        if user.id == current_user.id and not bool(data["is_active"]):
            return jsonify({"error": "You cannot disable your own account."}), 400
        user.is_active = bool(data["is_active"])
    db.session.commit()
    log_user_activity("ADMIN_USER_UPDATED", "user", user.id, f"Updated role={user.role}, active={user.is_active}")
    return jsonify({"message": "User updated", "user": user.to_dict()})


@admin_bp.route("/system-status", methods=["GET"])
@admin_required
def admin_system_status():
    mysql_ok, mysql_msg = check_mysql_health()
    spark_env = get_spark_environment_info(current_app.config)
    error_logs = ProcessingLog.query.filter_by(level="ERROR").order_by(ProcessingLog.logged_at.desc()).limit(25).all()
    failed_jobs = ProcessingJob.query.filter_by(status="failed").order_by(ProcessingJob.started_at.desc()).limit(20).all()
    configs = SystemConfig.query.order_by(SystemConfig.config_key.asc()).all()
    sources = DatasetSource.query.order_by(DatasetSource.id.asc()).all()

    return jsonify({
        "mysql": {"available": mysql_ok, "detail": mysql_msg},
        "bigdata": spark_env,
        "counts": {
            "users": User.query.count(),
            "datasets": Dataset.query.count(),
            "processing_jobs": ProcessingJob.query.count(),
            "failed_jobs": ProcessingJob.query.filter_by(status="failed").count(),
        },
        "processing_errors": [e.to_dict() for e in error_logs],
        "failed_jobs": [j.to_dict() for j in failed_jobs],
        "system_config": [c.to_dict() for c in configs],
        "sources": [s.to_dict() for s in sources],
    })


@admin_bp.route("/activity", methods=["GET"])
@admin_required
def admin_activity():
    logs = UserActivity.query.order_by(UserActivity.created_at.desc()).limit(100).all()
    return jsonify({"activity": [a.to_dict() for a in logs]})


@admin_bp.route("/sources/<int:source_id>", methods=["PATCH"])
@admin_required
def admin_toggle_source(source_id: int):
    src = db.session.get(DatasetSource, source_id)
    if not src:
        return jsonify({"error": "Source not found"}), 404
    data = request.get_json(silent=True) or {}
    if "is_enabled" in data:
        src.is_enabled = bool(data["is_enabled"])
    if "api_endpoint" in data and data["api_endpoint"]:
        src.api_endpoint = str(data["api_endpoint"]).strip()
    db.session.commit()
    log_user_activity("ADMIN_SOURCE_UPDATED", "dataset_source", src.id, f"Updated source {src.source_code}")
    return jsonify({"message": "Source configuration updated", "source": src.to_dict()})
