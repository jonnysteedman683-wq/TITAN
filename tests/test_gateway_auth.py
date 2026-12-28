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

    async def aclose(self) -> None:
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
    monkeypatch.setenv("TITAN_API_TOKEN", "test-token")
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
            headers={"Authorization": "Bearer test-token"},
        )

    assert unauthorized.status_code == 401
    assert authorized.status_code == 200
    assert len(ledger.published) == 1
    assert ledger.published[0][0] == "titan:tasks:incoming"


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
            headers={"Authorization": "Bearer test-token"},
        ) as websocket:
            websocket.send_text("ping")
            assert websocket.receive_text() == "pong"
