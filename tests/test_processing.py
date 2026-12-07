"""PySpark preprocessing, Spark SQL verification, and job logging tests."""
import io


def test_pyspark_processing_pipeline_and_logs(client):
    client.post("/api/auth/login", json={"username": "admin", "password": "Admin@PortPulse2026"})

    csv_bytes = (
        "date,portid,portname,country,iso3,portcalls,import,export\n"
        "2025-02-01,P_TEST,Port Alpha,AlphaLand,ALP,20,10000,9000\n"
        "2025-02-01,P_TEST,Port Alpha,AlphaLand,ALP,20,10000,9000\n"
        "2025-02-02,P_TEST,Port Alpha,AlphaLand,ALP,30,15000,12000\n"
        ",P_BAD,Invalid Row,AlphaLand,ALP,5,100,100\n"
    ).encode("utf-8")

    up = client.post(
        "/api/datasets/upload",
        data={
            "name": "Spark Cleaning Test",
            "category": "daily_port_activity",
            "is_synthetic": "false",
            "file": (io.BytesIO(csv_bytes), "spark_test.csv"),
        },
        content_type="multipart/form-data",
    )
    ds_id = up.get_json()["dataset"]["id"]

    run = client.post("/api/processing/run", json={"dataset_id": ds_id})
    assert run.status_code == 200
    job = run.get_json()["jobs"][0]
    assert job["status"] == "completed"
    assert job["input_row_count"] == 4
    assert job["rejected_row_count"] == 1
    assert job["duplicate_row_count"] == 1
    assert job["output_row_count"] == 2

    logs = client.get(f"/api/processing/jobs/{job['id']}/logs")
    assert logs.status_code == 200
    assert len(logs.get_json()["logs"]) >= 4
