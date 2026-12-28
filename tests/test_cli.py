import argparse
import json

import pytest

from titan import cli


class FakeResponse:
    def __init__(self, payload=None) -> None:
        self.payload = payload or {"ok": True}

    def raise_for_status(self) -> None:
        pass

    def json(self):
        return self.payload


class FakeHttpClient:
    clients = []

    def __init__(self, timeout: float) -> None:
        self.timeout = timeout
        self.calls = []
        self.__class__.clients.append(self)

    def __enter__(self):
        return self

    def __exit__(self, *args) -> None:
        pass

    def post(self, url: str, headers: dict, json=None):
        self.calls.append(("POST", url, headers, json, None))
        return FakeResponse()

    def get(self, url: str, headers: dict, params=None):
        self.calls.append(("GET", url, headers, None, params))
        return FakeResponse()


class FakeWebSocket:
    def __init__(self) -> None:
        self.messages = iter(
            [
                json.dumps(
                    {
                        "topic": "agent.heartbeat.worker",
                        "event": {
                            "event_type": "agent.heartbeat",
                            "sender": "worker",
                            "correlation_id": "correlation-test",
                            "payload": {"status": "alive"},
                        },
                    }
                ),
                "pong",
            ]
        )
        self.sent = []

    async def __aenter__(self):
        return self

    async def __aexit__(self, *args) -> None:
        pass

    def __aiter__(self):
        return self

    async def __anext__(self):
        try:
            return next(self.messages)
        except StopIteration:
            raise StopAsyncIteration

    async def send(self, message: str) -> None:
        self.sent.append(message)


def test_submit_uses_default_url_and_bearer_token(monkeypatch, capsys) -> None:
    FakeHttpClient.clients = []
    monkeypatch.setattr(cli.httpx, "Client", FakeHttpClient)
    monkeypatch.setenv("TITAN_API_TOKEN", "test-token-32bytes-secur3")
    monkeypatch.delenv("TITAN_GATEWAY_URL", raising=False)
    args = argparse.Namespace(url=None, goal="test goal", sender="cli-test")

    cli.cmd_submit(args)

    call = FakeHttpClient.clients[0].calls[0]
    assert call[0] == "POST"
    assert call[1] == "http://127.0.0.1:8080/tasks"
    assert call[2] == {"Authorization": "Bearer test-token-32bytes-secur3"}
    assert call[3] == {"goal": "test goal", "sender": "cli-test"}
    assert json.loads(capsys.readouterr().out) == {"ok": True}


def test_status_dlq_and_replay_commands(monkeypatch) -> None:
    FakeHttpClient.clients = []
    monkeypatch.setattr(cli.httpx, "Client", FakeHttpClient)
    monkeypatch.setenv("TITAN_API_TOKEN", "test-token-32bytes-secur3")

    cli.cmd_status(argparse.Namespace(url=None, correlation_id="corr-1"))
    cli.cmd_dlq(argparse.Namespace(url=None, count=10))
    cli.cmd_replay(argparse.Namespace(url=None, entry_id="5-0"))

    calls = [
        call
        for client in FakeHttpClient.clients
        for call in client.calls
    ]
    assert calls[0][1] == "http://127.0.0.1:8080/tasks/corr-1"
    assert calls[1][1] == "http://127.0.0.1:8080/dlq"
    assert calls[1][4] == {"count": 10}
    assert calls[2][1] == "http://127.0.0.1:8080/dlq/replay/5-0"
    assert all(call[2]["Authorization"] == "Bearer test-token-32bytes-secur3" for call in calls)


def test_missing_token_exits_with_usage_error(monkeypatch, capsys) -> None:
    monkeypatch.delenv("TITAN_API_TOKEN", raising=False)

    with pytest.raises(SystemExit) as error:
        cli._config(argparse.Namespace(url=None))

    assert error.value.code == 2
    assert "TITAN_API_TOKEN" in capsys.readouterr().err


def test_websocket_url_uses_secure_scheme() -> None:
    assert cli._websocket_url("http://127.0.0.1:8080") == (
        "ws://127.0.0.1:8080/ws/telemetry"
    )
    assert cli._websocket_url("https://gateway.example/base") == (
        "wss://gateway.example/base/ws/telemetry"
    )


async def test_watch_uses_authorization_header_without_token_in_url(
    monkeypatch, capsys
) -> None:
    connections = []
    websocket = FakeWebSocket()

    def connect(url: str, additional_headers=None):
        connections.append((url, additional_headers))
        return websocket

    monkeypatch.setattr(cli.websockets, "connect", connect)

    await cli._watch_telemetry("ws://127.0.0.1:8080/ws/telemetry", "test-token-32bytes-secur3")

    assert connections == [
        (
            "ws://127.0.0.1:8080/ws/telemetry",
            {"Authorization": "Bearer test-token-32bytes-secur3"},
        )
    ]
    assert "test-token-32bytes-secur3" not in connections[0][0]
    output = capsys.readouterr().out
    assert "agent.heartbeat.worker" in output
    assert "corr=correlat" in output
