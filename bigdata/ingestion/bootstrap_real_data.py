"""Bootstrap script to collect genuine real-world maritime datasets and run the PySpark pipeline.
Run: python -m bigdata.ingestion.bootstrap_real_data
"""
from __future__ import annotations
from datetime import datetime, timezone
from pathlib import Path
from app import app
from backend.database import db
from backend.models import Dataset, DatasetSource, ProcessingJob, User
from backend.utilities.helpers import generate_uid
from bigdata.ingestion.collectors import (
    collect_portwatch_chokepoints_reference,
    collect_portwatch_daily_chokepoints,
    collect_portwatch_daily_ports,
    collect_portwatch_maritime_connections,
    collect_portwatch_ports_reference,
    collect_unctad_lsci,
    collect_worldbank_cppi,
)
from bigdata.preprocessing.pipeline import run_processing_job
from bigdata.spark_jobs.spark_manager import get_spark_environment_info


def bootstrap():
    with app.app_context():
        raw_dir = Path(app.config["RAW_DATA_DIR"])
        raw_dir.mkdir(parents=True, exist_ok=True)
        admin = User.query.filter_by(role="admin").first()
        admin_id = admin.id if admin else None
        env_info = get_spark_environment_info(app.config)

        tasks = [
            ("imf_portwatch_ports_ref", lambda: collect_portwatch_ports_reference(raw_dir, max_records=2500)),
            ("imf_portwatch_chokepoints_ref", lambda: collect_portwatch_chokepoints_reference(raw_dir)),
            ("imf_portwatch_daily_ports", lambda: collect_portwatch_daily_ports(raw_dir, where="year >= 2024", max_records=10000)),
            ("imf_portwatch_daily_chokepoints", lambda: collect_portwatch_daily_chokepoints(raw_dir, where="year >= 2023", max_records=6000)),
            ("imf_portwatch_maritime_connections", lambda: collect_portwatch_maritime_connections(raw_dir, max_records=5000)),
            ("worldbank_cppi_performance", lambda: collect_worldbank_cppi(raw_dir)),
            ("unctad_lsci_connectivity", lambda: collect_unctad_lsci(raw_dir, max_records=6000)),
        ]

        total_rows = 0
        for code, fn in tasks:
            print(f"[COLLECT] Fetching {code}...")
            res = fn()
            prof = res["profile"]
            fp = Path(res["file_path"])
            src = DatasetSource.query.filter_by(source_code=code).first()

            existing = Dataset.query.filter_by(original_filename=fp.name, is_synthetic=False).first()
            if existing:
                ds = existing
                ds.row_count = prof["row_count"]
                ds.column_count = prof["column_count"]
                ds.missing_value_count = prof["missing_value_count"]
                ds.duplicate_row_count = prof["duplicate_row_count"]
                ds.file_size_bytes = fp.stat().st_size
                ds.schema_json = {"columns": prof["columns"], "dtypes": prof["dtypes"]}
                ds.status = "validated"
            else:
                ds = Dataset(
                    dataset_uid=generate_uid("ds"),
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
                    },
                    date_coverage_start=datetime.fromisoformat(prof["date_coverage_start"]).date() if prof.get("date_coverage_start") else None,
                    date_coverage_end=datetime.fromisoformat(prof["date_coverage_end"]).date() if prof.get("date_coverage_end") else None,
                    license_notes=src.license_info if src else "Official Open Data",
                    is_synthetic=False,
                    status="validated",
                    uploaded_by=admin_id,
                )
                db.session.add(ds)
            if src:
                src.last_synced_at = datetime.now(timezone.utc).replace(tzinfo=None)
            db.session.commit()

            print(f"[SPARK] Running PySpark pipeline for {ds.name} ({prof['row_count']} raw rows)...")
            job = ProcessingJob(
                job_uid=generate_uid("job"),
                dataset_id=ds.id,
                dataset_name=ds.name,
                job_type="full_analytics",
                execution_mode=env_info["execution_mode"],
                spark_master=env_info["spark_master"],
                hdfs_enabled=env_info["hdfs"]["available"],
                hive_enabled=env_info["hive"]["available"],
                status="queued",
                started_by=admin_id,
            )
            db.session.add(job)
            db.session.commit()
            done = run_processing_job(ds, job, app.config)
            print(f"   -> Job {done.job_uid}: status={done.status}, in={done.input_row_count}, out={done.output_row_count}, rej={done.rejected_row_count}, dup={done.duplicate_row_count}")
            total_rows += done.output_row_count

        print(f"\n[DONE] Combined genuine processed records across PortPulse datasets: {total_rows}")


if __name__ == "__main__":
    bootstrap()
