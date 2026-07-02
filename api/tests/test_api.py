from fastapi.testclient import TestClient

from app.main import app

client = TestClient(app)


def test_health():
    response = client.get("/health")
    assert response.status_code == 200
    assert response.json()["status"] == "ok"


def test_trigger_ingest():
    response = client.post("/api/admin/pipelines/trigger-ingest")
    assert response.status_code == 200
    assert response.json()["status"] == "accepted"
