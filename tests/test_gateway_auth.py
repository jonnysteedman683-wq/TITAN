import json
import logging

import pytest
from fastapi import WebSocketDisconnect
from fastapi.testclient import TestClient

from titan.gateway import create_gateway_app


class FakeTelemetry:
    def __init__(self) -> None:
        self.subscribed = False
        self.closed = False

    async def connect_subscriber(self, topic_prefix: str) -> None:
        self.subscribed = True

    async def listen(self):
        if False:
            yield "", ""

    async def close(self) -> None:
        self.closed = True


class FakeLedger:
    def __init__(self) -> None:
        self.published = []
        self.closed = False

    async def connect(self) -> None:
        pass

    async def close(self) -> None:
        self.closed = True

    async def publish(self, stream: str, envelope) -> str:
        self.published.append((stream, envelope))
        return "1-0"


def make_client(monkeypatch) -> tuple[TestClient, FakeLedger]:
    monkeypatch.setenv("TITAN_API_TOKEN", "test-token-32bytes-secur3")
    ledger = FakeLedger()
    app = create_gateway_app(ledger, FakeTelemetry())
    return TestClient(app), ledger


def test_rest_requires_bearer_token(monkeypatch) -> None:
    client, ledger = make_client(monkeypatch)

    with client:
        unauthorized = client.post("/tasks", json={"goal": "test"})
        authorized = client.post(
            "/tasks",
            json={"goal": "test"},
            headers={"Authorization": "Bearer test-token-32bytes-secur3"},
        )

    assert unauthorized.status_code == 401
    assert authorized.status_code == 200
    assert len(ledger.published) == 1
    assert ledger.published[0][0] == "titan:tasks:incoming"


def test_submit_accepts_task_tool_allowlist(monkeypatch) -> None:
    client, ledger = make_client(monkeypatch)

    with client:
        response = client.post(
            "/tasks",
            json={"goal": "test", "allowed_tools": ["run_safe_python"]},
            headers={"Authorization": "Bearer test-token-32bytes-secur3"},
        )

    assert response.status_code == 200
    assert ledger.published[0][1].payload["metadata"]["allowed_tools"] == [
        "run_safe_python"
    ]


def test_websocket_requires_bearer_token(monkeypatch) -> None:
    client, _ledger = make_client(monkeypatch)

    with client:
        with pytest.raises(WebSocketDisconnect) as error:
            with client.websocket_connect("/ws/telemetry"):
                pass

    assert error.value.code == 1008


def test_websocket_accepts_bearer_token_and_answers_ping(monkeypatch) -> None:
    client, _ledger = make_client(monkeypatch)

    with client:
        with client.websocket_connect(
            "/ws/telemetry",
            headers={"Authorization": "Bearer test-token-32bytes-secur3"},
        ) as websocket:
            websocket.send_text("ping")
            assert websocket.receive_text() == "pong"


def test_scoped_token_enforces_route_permissions(monkeypatch) -> None:
    client, _ledger = make_client(monkeypatch)
    monkeypatch.setenv(
        "TITAN_SCOPED_TOKENS",
        json.dumps({"submit-token-32bytes-secur3": ["tasks:submit"]}),
    )
    monkeypatch.delenv("TITAN_API_TOKEN")

    with client:
        submitted = client.post(
            "/tasks",
            json={"goal": "test"},
            headers={"Authorization": "Bearer submit-token-32bytes-secur3"},
        )
        forbidden = client.get(
            "/tasks/missing",
            headers={"Authorization": "Bearer submit-token-32bytes-secur3"},
        )
        with pytest.raises(WebSocketDisconnect) as error:
            with client.websocket_connect(
                "/ws/telemetry",
                headers={"Authorization": "Bearer submit-token-32bytes-secur3"},
            ):
                pass

    assert submitted.status_code == 200
    assert forbidden.status_code == 403
    assert error.value.code == 1008


def test_websocket_rejects_query_token(monkeypatch) -> None:
    client, _ledger = make_client(monkeypatch)

    with client:
        with pytest.raises(WebSocketDisconnect) as error:
            with client.websocket_connect(
                "/ws/telemetry?token=test-token-32bytes-secur3"
            ):
                pass

    assert error.value.code == 1008


def test_security_headers_and_rate_limit_response(monkeypatch) -> None:
    monkeypatch.setenv("TITAN_API_TOKEN", "test-token-32bytes-secur3")
    app = create_gateway_app(
        FakeLedger(),
        FakeTelemetry(),
        rate_limit_requests=1,
        rate_limit_window=60,
    )

    with TestClient(app) as client:
        first = client.get(
            "/health",
            headers={"Authorization": "Bearer test-token-32bytes-secur3"},
        )
        second = client.get(
            "/health",
            headers={"Authorization": "Bearer test-token-32bytes-secur3"},
        )

    assert first.status_code == 200
    assert first.headers["x-content-type-options"] == "nosniff"
    assert first.headers["x-frame-options"] == "DENY"
    assert "default-src 'self'" in first.headers["content-security-policy"]
    assert second.status_code == 429
    assert second.headers["retry-after"] == "60"
    assert second.headers["x-content-type-options"] == "nosniff"


def test_auth_and_permission_failures_are_audited(
    monkeypatch, caplog
) -> None:
    client, _ledger = make_client(monkeypatch)
    monkeypatch.setenv(
        "TITAN_SCOPED_TOKENS",
        json.dumps({"submit-token-32bytes-secur3": ["tasks:submit"]}),
    )

    with caplog.at_level(logging.INFO, logger="titan.gateway"):
        with client:
            client.get("/health")
            client.get(
                "/tasks/missing",
                headers={
                    "Authorization": "Bearer submit-token-32bytes-secur3"
                },
            )

    assert "Gateway authentication failed" in caplog.messages
    assert "Gateway permission denied" in caplog.messages
