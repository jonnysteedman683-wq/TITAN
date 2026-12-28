import json

from fastapi.testclient import TestClient

from titan.sandbox import create_sandbox_app

TOKEN = "sandbox-token-32bytes-secur3"
AUTH = {"Authorization": f"Bearer {TOKEN}"}


def make_client(monkeypatch) -> TestClient:
    monkeypatch.setenv("TITAN_SANDBOX_TOKEN", TOKEN)
    return TestClient(create_sandbox_app())


def test_execute_requires_bearer_token(monkeypatch) -> None:
    with make_client(monkeypatch) as client:
        response = client.post("/execute", json={"code": "print(1)"})

    assert response.status_code == 401


def test_execute_rejects_unsafe_code(monkeypatch) -> None:
    with make_client(monkeypatch) as client:
        response = client.post(
            "/execute", json={"code": "import os"}, headers=AUTH
        )

    assert response.status_code == 422


def test_execute_runs_allowlisted_code(monkeypatch) -> None:
    async def fake_docker(code: str) -> str:
        assert code == "print(1)"
        return json.dumps(
            {"exit_code": 0, "stdout": "1", "stderr": ""}
        )

    monkeypatch.setattr("titan.sandbox._run_python_docker", fake_docker)

    with make_client(monkeypatch) as client:
        response = client.post(
            "/execute", json={"code": "print(1)"}, headers=AUTH
        )

    assert response.status_code == 200
    assert response.json() == {
        "exit_code": 0,
        "stdout": "1",
        "stderr": "",
    }
