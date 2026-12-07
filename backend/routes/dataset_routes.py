"""Dataset Management & Real-World Source Integration REST API routes."""
from datetime import datetime, timezone
from pathlib import Path
import pandas as pd
from flask import Blueprint, current_app, jsonify, request, send_file
from flask_login import current_user
from backend.database import db
from backend.models import Dataset, DatasetSource
from backend.utilities.helpers import (
    api_login_required,
    generate_uid,
    is_allowed_file,
    log_user_activity,
    safe_upload_filename,
)
from bigdata.ingestion.collectors import COLLECTOR_REGISTRY
from bigdata.validation.schema_validator import load_dataframe_preview, profile_dataset

datasets_bp = Blueprint("datasets_api", __name__)


@datasets_bp.route("/api/datasets", methods=["GET"])
@api_login_required
def list_datasets():
    items = Dataset.query.order_by(Dataset.imported_at.desc()).all()
    return jsonify({"datasets": [d.to_dict() for d in items]})


@datasets_bp.route("/api/datasets/upload", methods=["POST"])
@api_login_required
def upload_dataset():
    if "file" not in request.files:
        return jsonify({"error": "No file part in upload request."}), 400
    file = request.files["file"]
    if not file or not file.filename:
        return jsonify({"error": "No file selected."}), 400

    allowed = current_app.config["ALLOWED_EXTENSIONS"]
    if not is_allowed_file(file.filename, allowed):
        return jsonify({"error": f"Unsupported file type. Allowed: {sorted(allowed)}"}), 400

    safe_name = safe_upload_filename(file.filename)
    ext = safe_name.rsplit(".", 1)[1].lower()
    uid = generate_uid("ds")
    dest_path = Path(current_app.config["UPLOADS_DIR"]) / f"{uid}_{safe_name}"
    dest_path.parent.mkdir(parents=True, exist_ok=True)
    file.save(dest_path)

    category = (request.form.get("category") or "other").strip()
    valid_cats = {
        "daily_port_activity", "port_performance", "chokepoint_activity",
        "shipping_connectivity", "port_reference", "geographic_port_location",
        "maritime_connections", "other",
    }
    if category not in valid_cats:
        category = "other"

    is_synthetic = str(request.form.get("is_synthetic", "false")).lower() in ("true", "1", "yes", "on")
    dataset_name = (request.form.get("name") or safe_name).strip()[:200]
    source_label = (request.form.get("source_label") or ("Synthetic Demo Upload" if is_synthetic else "Manual User Upload")).strip()[:200]

    try:
        prof = profile_dataset(dest_path, category=category, file_format=ext)
    except Exception as exc:
        dest_path.unlink(missing_ok=True)
        return jsonify({"error": f"Failed to parse uploaded file: {exc}"}), 400

    ds = Dataset(
        dataset_uid=uid,
        name=dataset_name,
        category=category,
        source_label=source_label,
        original_filename=safe_name,
        stored_raw_path=str(dest_path),
        file_format=ext,
        file_size_bytes=dest_path.stat().st_size,
        row_count=prof["row_count"],
        column_count=prof["column_count"],
        missing_value_count=prof["missing_value_count"],
        duplicate_row_count=prof["duplicate_row_count"],
        schema_json={"columns": prof["columns"], "dtypes": prof["dtypes"]},
        quality_summary_json={
            "missing_by_column": prof["missing_by_column"],
            "validation_passed": prof["validation_passed"],
            "missing_required_column_groups": prof["missing_required_column_groups"],
        },
        date_coverage_start=datetime.fromisoformat(prof["date_coverage_start"]).date() if prof.get("date_coverage_start") else None,
        date_coverage_end=datetime.fromisoformat(prof["date_coverage_end"]).date() if prof.get("date_coverage_end") else None,
        license_notes=request.form.get("license_notes") or "User-provided dataset",
        is_synthetic=is_synthetic,
        status="validated" if prof["validation_passed"] else "raw",
        uploaded_by=current_user.id,
    )
    db.session.add(ds)
    db.session.commit()
    log_user_activity("DATASET_UPLOADED", "dataset", ds.id, f"Uploaded {safe_name} ({prof['row_count']} rows, synthetic={is_synthetic})")
    return jsonify({"message": "Dataset uploaded and profiled", "dataset": ds.to_dict()}), 201


@datasets_bp.route("/api/datasets/<int:dataset_id>", methods=["GET"])
@api_login_required
def get_dataset_detail(dataset_id: int):
    ds = db.session.get(Dataset, dataset_id)
    if not ds:
        return jsonify({"error": "Dataset not found"}), 404
    return jsonify({"dataset": ds.to_dict()})


@datasets_bp.route("/api/datasets/<int:dataset_id>/preview", methods=["GET"])
@api_login_required
def preview_dataset(dataset_id: int):
    ds = db.session.get(Dataset, dataset_id)
    if not ds:
        return jsonify({"error": "Dataset not found"}), 404
    limit = min(int(request.args.get("limit", 50)), 200)
    try:
        df = load_dataframe_preview(ds.stored_raw_path, file_format=ds.file_format, max_rows=limit)
        records = df.astype(object).where(pd.notna(df), None).to_dict(orient="records")
        return jsonify({"columns": [str(c) for c in df.columns], "rows": records, "preview_count": len(records)})
    except Exception as exc:
        return jsonify({"error": f"Unable to preview dataset: {exc}"}), 500


@datasets_bp.route("/api/datasets/<int:dataset_id>/download", methods=["GET"])
@api_login_required
def download_dataset(dataset_id: int):
    ds = db.session.get(Dataset, dataset_id)
    if not ds:
        return jsonify({"error": "Dataset not found"}), 404
    p = Path(ds.stored_raw_path)
    if not p.exists():
        return jsonify({"error": "Dataset file missing on disk"}), 404
    log_user_activity("DATASET_DOWNLOADED", "dataset", ds.id, f"Downloaded {ds.original_filename}")
    return send_file(p, as_attachment=True, download_name=ds.original_filename)


@datasets_bp.route("/api/datasets/<int:dataset_id>", methods=["DELETE"])
@api_login_required
def delete_dataset(dataset_id: int):
    ds = db.session.get(Dataset, dataset_id)
    if not ds:
        return jsonify({"error": "Dataset not found"}), 404
    if current_user.role != "admin" and ds.uploaded_by != current_user.id:
        return jsonify({"error": "Only administrators or the uploader can delete this dataset."}), 403
    raw_p = Path(ds.stored_raw_path)
    if raw_p.exists() and "uploads" in str(raw_p):
        raw_p.unlink(missing_ok=True)
    name = ds.name
    db.session.delete(ds)
    db.session.commit()
    log_user_activity("DATASET_DELETED", "dataset", dataset_id, f"Deleted dataset {name}")
    return jsonify({"message": f"Dataset '{name}' removed."})


@datasets_bp.route("/api/sources", methods=["GET"])
@api_login_required
def list_sources():
    sources = DatasetSource.query.order_by(DatasetSource.id.asc()).all()
    return jsonify({"sources": [s.to_dict() for s in sources]})


@datasets_bp.route("/api/sources/<int:source_id>/metadata", methods=["GET"])
@api_login_required
def get_source_metadata(source_id: int):
    src = db.session.get(DatasetSource, source_id)
    if not src:
        return jsonify({"error": "Source not found"}), 404
    related_datasets = Dataset.query.filter_by(source_id=src.id).order_by(Dataset.imported_at.desc()).all()
    return jsonify({"source": src.to_dict(), "datasets": [d.to_dict() for d in related_datasets]})


@datasets_bp.route("/api/sources/import", methods=["POST"])
@api_login_required
def import_from_source():
    data = request.get_json(silent=True) or {}
    source_code = (data.get("source_code") or "").strip()
    if source_code not in COLLECTOR_REGISTRY:
        return jsonify({"error": f"Unknown source_code '{source_code}'. Available: {list(COLLECTOR_REGISTRY.keys())}"}), 400

    src = DatasetSource.query.filter_by(source_code=source_code).first()
    raw_dir = Path(current_app.config["RAW_DATA_DIR"])
    raw_dir.mkdir(parents=True, exist_ok=True)

    try:
        collector = COLLECTOR_REGISTRY[source_code]
        kwargs = {}
        if "max_records" in data and source_code in (
            "imf_portwatch_daily_ports",
            "imf_portwatch_daily_chokepoints",
            "imf_portwatch_maritime_connections",
            "imf_portwatch_ports_ref",
            "unctad_lsci_connectivity",
        ):
            kwargs["max_records"] = min(max(int(data["max_records"]), 100), 25000)

        res = collector(raw_dir, **kwargs)
        prof = res["profile"]
        fp = Path(res["file_path"])
        uid = generate_uid("ds")

        ds = Dataset(
            dataset_uid=uid,
            name=res["name"],
            category=res["category"],
            source_id=src.id if src else None,
            source_label=res["source_label"],
            original_filename=fp.name,
            stored_raw_path=str(fp),
            file_format=res["file_format"],
            file_size_bytes=fp.stat().st_size,
            row_count=prof["row_count"],
            column_count=prof["column_count"],
            missing_value_count=prof["missing_value_count"],
            duplicate_row_count=prof["duplicate_row_count"],
            schema_json={"columns": prof["columns"], "dtypes": prof["dtypes"]},
            quality_summary_json={
                "missing_by_column": prof["missing_by_column"],
                "validation_passed": prof["validation_passed"],
                "missing_required_column_groups": prof["missing_required_column_groups"],
            },
            date_coverage_start=datetime.fromisoformat(prof["date_coverage_start"]).date() if prof.get("date_coverage_start") else None,
            date_coverage_end=datetime.fromisoformat(prof["date_coverage_end"]).date() if prof.get("date_coverage_end") else None,
            license_notes=src.license_info if src else "Official external open data",
            is_synthetic=False,
            status="validated" if prof["validation_passed"] else "raw",
            uploaded_by=current_user.id,
        )
        db.session.add(ds)
        if src:
            src.last_synced_at = datetime.now(timezone.utc).replace(tzinfo=None)
        db.session.commit()
        log_user_activity("SOURCE_IMPORTED", "dataset", ds.id, f"Imported {prof['row_count']} records from {source_code}")
        return jsonify({"message": f"Successfully imported {prof['row_count']} records from {res['name']}", "dataset": ds.to_dict()}), 201
    except Exception as exc:
        db.session.rollback()
        return jsonify({"error": f"External source import failed: {exc}"}), 502
