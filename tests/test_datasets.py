"""Dataset upload, validation, missing/duplicate profiling, and preview tests."""
import io


def test_upload_preview_and_delete_dataset(client):
    client.post("/api/auth/login", json={"username": "admin", "password": "Admin@PortPulse2026"})

    csv_content = (
        "date,port_id,port_name,country,portcalls,import,export\n"
        "2025-01-01,PORT1,Singapore,Singapore,120,500000,450000\n"
        "2025-01-01,PORT1,Singapore,Singapore,120,500000,450000\n"
        "2025-01-02,PORT1,Singapore,Singapore,130,,460000\n"
    ).encode("utf-8")

    resp = client.post(
        "/api/datasets/upload",
        data={
            "name": "Test Daily Ports",
            "category": "daily_port_activity",
            "is_synthetic": "true",
            "file": (io.BytesIO(csv_content), "test_ports.csv"),
        },
        content_type="multipart/form-data",
    )
    assert resp.status_code == 201
    ds = resp.get_json()["dataset"]
    assert ds["row_count"] == 3
    assert ds["duplicate_row_count"] == 1
    assert ds["missing_value_count"] == 1
    assert ds["is_synthetic"] is True

    prev = client.get(f"/api/datasets/{ds['id']}/preview")
    assert prev.status_code == 200
    assert len(prev.get_json()["rows"]) == 3

    dl = client.get(f"/api/datasets/{ds['id']}/download")
    assert dl.status_code == 200
    dl.close()

    dele = client.delete(f"/api/datasets/{ds['id']}")
    assert dele.status_code == 200
