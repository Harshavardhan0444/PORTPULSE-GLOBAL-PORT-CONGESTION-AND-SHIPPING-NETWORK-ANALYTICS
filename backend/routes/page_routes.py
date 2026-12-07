"""Protected HTML page routes for all 13 PortPulse modules."""
from flask import Blueprint, current_app, redirect, render_template, url_for
from flask_login import current_user, login_required
from backend.utilities.helpers import admin_required
from bigdata.spark_jobs.spark_manager import get_spark_environment_info

pages_bp = Blueprint("pages", __name__)


@pages_bp.app_context_processor
def inject_runtime_badge():
    try:
        env = get_spark_environment_info(current_app.config)
    except Exception:
        env = {"execution_mode": "Spark Local Mode", "hdfs": {"available": False}, "hive": {"available": False}}
    return {"runtime_env": env}


@pages_bp.route("/")
def index_page():
    if current_user.is_authenticated:
        return redirect(url_for("pages.dashboard_page"))
    return redirect(url_for("pages.login_page"))


@pages_bp.route("/login")
def login_page():
    if current_user.is_authenticated:
        return redirect(url_for("pages.dashboard_page"))
    return render_template("auth/login.html")


@pages_bp.route("/register")
def register_page():
    if current_user.is_authenticated:
        return redirect(url_for("pages.dashboard_page"))
    return render_template("auth/register.html")


@pages_bp.route("/forgot-password")
def forgot_password_page():
    return render_template("auth/forgot_password.html")


@pages_bp.route("/profile")
@login_required
def profile_page():
    return render_template("auth/profile.html", active_page="profile")


@pages_bp.route("/dashboard")
@login_required
def dashboard_page():
    return render_template("modules/dashboard.html", active_page="dashboard")


@pages_bp.route("/explorer")
@login_required
def explorer_page():
    return render_template("modules/explorer.html", active_page="explorer")


@pages_bp.route("/congestion")
@login_required
def congestion_page():
    return render_template("modules/congestion.html", active_page="congestion")


@pages_bp.route("/network")
@login_required
def network_page():
    return render_template("modules/network.html", active_page="network")


@pages_bp.route("/chokepoints")
@login_required
def chokepoints_page():
    return render_template("modules/chokepoints.html", active_page="chokepoints")


@pages_bp.route("/performance")
@login_required
def performance_page():
    return render_template("modules/performance.html", active_page="performance")


@pages_bp.route("/import-export")
@login_required
def import_export_page():
    return render_template("modules/import_export.html", active_page="import_export")


@pages_bp.route("/datasets")
@login_required
def datasets_page():
    return render_template("modules/datasets.html", active_page="datasets")


@pages_bp.route("/processing")
@login_required
def processing_page():
    return render_template("modules/processing.html", active_page="processing")


@pages_bp.route("/comparison")
@login_required
def comparison_page():
    return render_template("modules/comparison.html", active_page="comparison")


@pages_bp.route("/reports")
@login_required
def reports_page():
    return render_template("modules/reports.html", active_page="reports")


@pages_bp.route("/admin")
@admin_required
def admin_page():
    return render_template("modules/admin.html", active_page="admin")
