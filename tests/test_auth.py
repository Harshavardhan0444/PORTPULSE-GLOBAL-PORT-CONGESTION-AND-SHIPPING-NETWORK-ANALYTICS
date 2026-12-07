"""Authentication and authorization tests."""


def test_protected_routes_redirect_or_401(client):
    assert client.get("/dashboard").status_code == 302
    assert client.get("/api/dashboard/summary").status_code == 401


def test_register_login_profile_logout(client):
    reg = client.post("/api/auth/register", json={
        "username": "mariner1",
        "email": "mariner1@example.com",
        "full_name": "Mariner One",
        "password": "StrongPassword123",
    })
    assert reg.status_code == 201
    assert reg.get_json()["user"]["role"] == "analyst"

    # Analyst cannot access admin endpoints
    assert client.get("/api/admin/users").status_code == 403

    # Profile update
    prof = client.put("/api/auth/profile", json={"full_name": "Mariner Updated", "organization": "Port Lab"})
    assert prof.status_code == 200
    assert prof.get_json()["user"]["full_name"] == "Mariner Updated"

    # Logout & login
    assert client.post("/api/auth/logout").status_code == 200
    login = client.post("/api/auth/login", json={"username": "admin", "password": "Admin@PortPulse2026"})
    assert login.status_code == 200
    assert client.get("/api/admin/users").status_code == 200


def test_forgot_and_reset_password(client):
    fp = client.post("/api/auth/forgot-password", json={"email": "analyst@portpulse.local"})
    assert fp.status_code == 200
    token = fp.get_json()["reset_token"]
    rs = client.post("/api/auth/reset-password", json={
        "email": "analyst@portpulse.local",
        "token": token,
        "new_password": "NewAnalystPassword99",
    })
    assert rs.status_code == 200
    assert client.post("/api/auth/login", json={"username": "analyst", "password": "NewAnalystPassword99"}).status_code == 200
