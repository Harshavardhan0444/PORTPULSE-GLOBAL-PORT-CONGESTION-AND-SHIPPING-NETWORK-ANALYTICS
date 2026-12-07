"""Analytics engine, Port Activity Pressure Index, and Report generation tests."""
import io


def test_analytics_pressure_index_and_reports(client):
    client.post("/api/auth/login", json={"username": "admin", "password": "Admin@PortPulse2026"})

    csv_bytes = (
        "date,portid,portname,country,iso3,portcalls,import,export\n"
        "2025-03-01,P_SGP,Singapore,Singapore,SGP,100,400000,380000\n"
        "2025-03-02,P_SGP,Singapore,Singapore,SGP,100,410000,390000\n"
        "2025-03-03,P_SGP,Singapore,Singapore,SGP,160,600000,520000\n"
    ).encode("utf-8")

    up = client.post(
        "/api/datasets/upload",
        data={
            "name": "Analytics Test Ports",
            "category": "daily_port_activity",
            "is_synthetic": "false",
            "file": (io.BytesIO(csv_bytes), "analytics_ports.csv"),
        },
        content_type="multipart/form-data",
    )
    ds_id = up.get_json()["dataset"]["id"]
    client.post("/api/processing/run", json={"dataset_id": ds_id})

    summary = client.get("/api/dashboard/summary").get_json()
    assert summary["total_port_calls"] == 360

    cong = client.get("/api/analytics/congestion-indicators?start_date=2025-03-03&end_date=2025-03-03").get_json()
    rec = cong["records"][0]
    # Historical average = (100+100+160)/3 = 120.0; on 2025-03-03 calls=160 => Pressure Index = 133.33
    assert rec["historical_avg_calls"] == 120.0
    assert abs(rec["pressure_index_period"] - 133.33) < 0.1

    for fmt in ("pdf", "csv", "xlsx"):
        rpt = client.post("/api/reports/generate", json={"report_type": "port_congestion", "export_format": fmt})
        assert rpt.status_code == 201
        rid = rpt.get_json()["report"]["id"]
        dl = client.get(f"/api/reports/{rid}/download")
        assert dl.status_code == 200
        dl.close()
