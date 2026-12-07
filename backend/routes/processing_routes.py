"""Big Data Processing REST API routes (PySpark, Spark SQL, Parquet, optional HDFS/Hive)."""
from flask import Blueprint, current_app, jsonify, request
from flask_login import current_user
from backend.database import db
from backend.models import Dataset, ProcessingJob, ProcessingLog
from backend.utilities.helpers import api_login_required, generate_uid, log_user_activity
from bigdata.preprocessing.pipeline import run_processing_job
from bigdata.spark_jobs.spark_manager import get_spark_environment_info

processing_bp = Blueprint("processing_api", __name__, url_prefix="/api/processing")


@processing_bp.route("/environment", methods=["GET"])
@api_login_required
def get_processing_environment():
    return jsonify(get_spark_environment_info(current_app.config))


@processing_bp.route("/run", methods=["POST"])
@api_login_required
def run_processing():
    data = request.get_json(silent=True) or {}
    dataset_id = data.get("dataset_id")
    job_type = data.get("job_type", "full_analytics")

    if dataset_id:
        datasets = [db.session.get(Dataset, int(dataset_id))]
        if not datasets[0]:
            return jsonify({"error": "Dataset not found"}), 404
    else:
        # Process all genuine validated/raw datasets (reference tables first for integration)
        priority = {"port_reference": 1, "geographic_port_location": 2, "daily_port_activity": 3, "chokepoint_activity": 4}
        all_ds = Dataset.query.filter_by(is_synthetic=False).all()
        datasets = sorted(all_ds, key=lambda d: priority.get(d.category, 10))
        if not datasets:
            return jsonify({"error": "No datasets available to process. Import or upload a dataset first."}), 400

    env_info = get_spark_environment_info(current_app.config)
    jobs_out = []
    for ds in datasets:
        job = ProcessingJob(
            job_uid=generate_uid("job"),
            dataset_id=ds.id,
            dataset_name=ds.name,
            job_type=job_type if job_type in ("ingest_clean", "full_analytics", "chokepoint_pipeline", "network_pipeline", "performance_pipeline") else "full_analytics",
            execution_mode=env_info["execution_mode"],
            spark_master=env_info["spark_master"],
            hdfs_enabled=env_info["hdfs"]["available"],
            hive_enabled=env_info["hive"]["available"],
            status="queued",
            started_by=current_user.id,
        )
        db.session.add(job)
        db.session.commit()

        completed_job = run_processing_job(ds, job, current_app.config)
        jobs_out.append(completed_job.to_dict())
        log_user_activity("SPARK_JOB_RUN", "processing_job", completed_job.id, f"Job {completed_job.job_uid} ({completed_job.status}) for {ds.name}")

    return jsonify({"message": f"Executed {len(jobs_out)} PySpark processing job(s).", "jobs": jobs_out})


@processing_bp.route("/jobs", methods=["GET"])
@api_login_required
def list_jobs():
    jobs = ProcessingJob.query.order_by(ProcessingJob.started_at.desc()).limit(100).all()
    return jsonify({"jobs": [j.to_dict() for j in jobs]})


@processing_bp.route("/jobs/<int:job_id>", methods=["GET"])
@api_login_required
def get_job(job_id: int):
    job = db.session.get(ProcessingJob, job_id)
    if not job:
        return jsonify({"error": "Processing job not found"}), 404
    return jsonify({"job": job.to_dict()})


@processing_bp.route("/jobs/<int:job_id>/logs", methods=["GET"])
@api_login_required
def get_job_logs(job_id: int):
    job = db.session.get(ProcessingJob, job_id)
    if not job:
        return jsonify({"error": "Processing job not found"}), 404
    logs = ProcessingLog.query.filter_by(job_id=job_id).order_by(ProcessingLog.id.asc()).all()
    return jsonify({"job": job.to_dict(), "logs": [l.to_dict() for l in logs]})
