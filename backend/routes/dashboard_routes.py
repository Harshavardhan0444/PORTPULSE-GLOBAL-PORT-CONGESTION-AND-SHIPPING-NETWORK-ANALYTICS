"""Dashboard REST API routes."""
from flask import Blueprint, current_app, jsonify, request
from backend.models import Dataset
from backend.utilities.helpers import api_login_required
from bigdata.analytics.engine import PortPulseAnalyticsEngine

dashboard_bp = Blueprint("dashboard_api", __name__, url_prefix="/api/dashboard")


def _extract_filters() -> dict:
    return {
        "start_date": request.args.get("start_date", "").strip(),
        "end_date": request.args.get("end_date", "").strip(),
        "country": request.args.get("country", "").strip(),
        "region": request.args.get("region", "").strip(),
        "port_id": request.args.get("port_id", "").strip(),
    }


@dashboard_bp.route("/summary", methods=["GET"])
@api_login_required
def api_dashboard_summary():
    engine = PortPulseAnalyticsEngine(current_app.config["PROCESSED_DATA_DIR"])
    summary = engine.get_dashboard_summary(_extract_filters())
    summary["datasets_processed"] = Dataset.query.filter_by(status="processed", is_synthetic=False).count()
    summary["total_datasets_registered"] = Dataset.query.count()
    return jsonify(summary)


@dashboard_bp.route("/activity-trends", methods=["GET"])
@api_login_required
def api_dashboard_trends():
    engine = PortPulseAnalyticsEngine(current_app.config["PROCESSED_DATA_DIR"])
    return jsonify(engine.get_activity_trends(_extract_filters()))


@dashboard_bp.route("/top-ports", methods=["GET"])
@api_login_required
def api_dashboard_top_ports():
    limit = min(int(request.args.get("limit", 10)), 50)
    engine = PortPulseAnalyticsEngine(current_app.config["PROCESSED_DATA_DIR"])
    return jsonify({"ports": engine.get_top_ports(_extract_filters(), limit=limit)})
