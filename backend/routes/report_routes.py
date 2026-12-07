"""Reports generation and download REST API routes."""
from pathlib import Path
from flask import Blueprint, current_app, jsonify, request, send_file
from flask_login import current_user
from backend.database import db
from backend.models import ReportHistory
from backend.services.report_service import REPORT_TITLES, generate_report_file
from backend.utilities.helpers import api_login_required, generate_uid, log_user_activity

reports_bp = Blueprint("reports_api", __name__, url_prefix="/api/reports")


@reports_bp.route("", methods=["GET"])
@api_login_required
def list_reports():
    reports = ReportHistory.query.order_by(ReportHistory.generated_at.desc()).limit(100).all()
    return jsonify({"reports": [r.to_dict() for r in reports], "report_types": REPORT_TITLES})


@reports_bp.route("/generate", methods=["POST"])
@api_login_required
def generate_report():
    data = request.get_json(silent=True) or {}
    report_type = (data.get("report_type") or "global_port_activity").strip()
    export_format = (data.get("export_format") or "pdf").strip().lower()
    filters = data.get("filters") or {}

    if report_type not in REPORT_TITLES:
        return jsonify({"error": f"Invalid report_type. Choose from {list(REPORT_TITLES.keys())}"}), 400
    if export_format not in ("pdf", "csv", "xlsx"):
        return jsonify({"error": "Invalid export_format. Choose pdf, csv, or xlsx."}), 400

    uid = generate_uid("rpt")
    try:
        meta = generate_report_file(
            report_uid=uid,
            report_type=report_type,
            export_format=export_format,
            filters=filters,
            processed_dir=Path(current_app.config["PROCESSED_DATA_DIR"]),
            reports_dir=Path(current_app.config["REPORTS_DIR"]),
        )
        rpt = ReportHistory(
            report_uid=uid,
            title=meta["title"],
            report_type=report_type,
            export_format=export_format,
            filters_json=filters,
            data_source_summary=meta["data_source_summary"],
            record_count=meta["record_count"],
            file_path=meta["file_path"],
            file_size_bytes=meta["file_size_bytes"],
            generated_by=current_user.id,
        )
        db.session.add(rpt)
        db.session.commit()
        log_user_activity("REPORT_GENERATED", "report", rpt.id, f"Generated {report_type}.{export_format}")
        return jsonify({"message": "Report generated successfully", "report": rpt.to_dict()}), 201
    except Exception as exc:
        db.session.rollback()
        return jsonify({"error": f"Report generation failed: {exc}"}), 500


@reports_bp.route("/<int:report_id>/download", methods=["GET"])
@api_login_required
def download_report(report_id: int):
    rpt = db.session.get(ReportHistory, report_id)
    if not rpt:
        return jsonify({"error": "Report not found"}), 404
    p = Path(rpt.file_path)
    if not p.exists():
        return jsonify({"error": "Generated report file missing from disk"}), 404
    log_user_activity("REPORT_DOWNLOADED", "report", rpt.id, f"Downloaded {p.name}")
    return send_file(p, as_attachment=True, download_name=p.name)
