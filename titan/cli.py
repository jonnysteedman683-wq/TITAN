from __future__ import annotations

import argparse
import asyncio
import contextlib
import json
import os
import sys
from urllib.parse import urlsplit, urlunsplit

import httpx
import websockets

DEFAULT_BASE_URL = "http://127.0.0.1:8080"


def _config(args: argparse.Namespace) -> tuple[str, str]:
    base_url = (
        args.url
        or os.environ.get("TITAN_GATEWAY_URL")
        or DEFAULT_BASE_URL
    ).rstrip("/")
    token = os.environ.get("TITAN_API_TOKEN", "")
    if not token:
        print(
            "Error: TITAN_API_TOKEN environment variable is required.",
            file=sys.stderr,
        )
        raise SystemExit(2)
    return base_url, token


def _headers(token: str) -> dict[str, str]:
    return {"Authorization": f"Bearer {token}"}


def cmd_submit(args: argparse.Namespace) -> None:
    base_url, token = _config(args)
    payload = {"goal": args.goal, "sender": args.sender}
    with httpx.Client(timeout=15.0) as client:
        response = client.post(
            f"{base_url}/tasks", headers=_headers(token), json=payload
        )
        response.raise_for_status()
        print(json.dumps(response.json(), indent=2))


def cmd_status(args: argparse.Namespace) -> None:
    base_url, token = _config(args)
    with httpx.Client(timeout=15.0) as client:
        response = client.get(
            f"{base_url}/tasks/{args.correlation_id}",
            headers=_headers(token),
        )
        response.raise_for_status()
        print(json.dumps(response.json(), indent=2))


def cmd_dlq(args: argparse.Namespace) -> None:
    base_url, token = _config(args)
    with httpx.Client(timeout=15.0) as client:
        response = client.get(
            f"{base_url}/dlq",
            params={"count": args.count},
            headers=_headers(token),
        )
        response.raise_for_status()
        print(json.dumps(response.json(), indent=2))


def cmd_replay(args: argparse.Namespace) -> None:
    base_url, token = _config(args)
    with httpx.Client(timeout=15.0) as client:
        response = client.post(
            f"{base_url}/dlq/replay/{args.entry_id}",
            headers=_headers(token),
        )
        response.raise_for_status()
        print(json.dumps(response.json(), indent=2))


def _websocket_url(base_url: str) -> str:
    parsed = urlsplit(base_url)
    scheme = "wss" if parsed.scheme == "https" else "ws"
    path = parsed.path.rstrip("/") + "/ws/telemetry"
    return urlunsplit((scheme, parsed.netloc, path, "", ""))


async def _watch_telemetry(ws_url: str, token: str = "") -> None:
    headers = _headers(token) if token else None
    async with websockets.connect(
        ws_url, additional_headers=headers
    ) as websocket:
        async def ping_loop() -> None:
            while True:
                await asyncio.sleep(15.0)
                await websocket.send("ping")

        ping_task = asyncio.create_task(ping_loop())
        try:
            async for raw in websocket:
                if raw == "pong":
                    continue
                try:
                    event = json.loads(raw)
                except (json.JSONDecodeError, TypeError):
                    print(raw)
                    continue
                if not isinstance(event, dict):
                    print(raw)
                    continue
                topic = event.get("topic", "unknown")
                envelope = event.get("event", {})
                if not isinstance(envelope, dict):
                    envelope = {}
                event_type = envelope.get("event_type", "")
                sender = envelope.get("sender", "")
                correlation = str(envelope.get("correlation_id", ""))[:8]
                print(
                    f"[{topic}] {event_type} sender={sender} "
                    f"corr={correlation} payload={envelope.get('payload')}"
                )
        finally:
            ping_task.cancel()
            with contextlib.suppress(asyncio.CancelledError):
                await ping_task


def cmd_watch(args: argparse.Namespace) -> None:
    base_url, token = _config(args)
    try:
        asyncio.run(_watch_telemetry(_websocket_url(base_url), token))
    except KeyboardInterrupt:
        pass


def main() -> None:
    parser = argparse.ArgumentParser(
        prog="titan", description="TITAN cluster CLI"
    )
    parser.add_argument(
        "--url",
        help="Gateway base URL (default: http://127.0.0.1:8080)",
    )
    subparsers = parser.add_subparsers(dest="command", required=True)

    submit_parser = subparsers.add_parser(
        "submit", help="Submit a task to the orchestrator"
    )
    submit_parser.add_argument("goal", help="Natural-language task goal")
    submit_parser.add_argument("--sender", default="titan-cli")
    submit_parser.set_defaults(func=cmd_submit)

    status_parser = subparsers.add_parser(
        "status", help="Inspect task state by correlation ID"
    )
    status_parser.add_argument("correlation_id")
    status_parser.set_defaults(func=cmd_status)

    dlq_parser = subparsers.add_parser(
        "dlq", help="List dead-lettered tasks"
    )
    dlq_parser.add_argument("--count", type=int, default=25)
    dlq_parser.set_defaults(func=cmd_dlq)

    replay_parser = subparsers.add_parser(
        "replay", help="Replay a DLQ entry to the incoming stream"
    )
    replay_parser.add_argument("entry_id")
    replay_parser.set_defaults(func=cmd_replay)

    watch_parser = subparsers.add_parser(
        "watch", help="Tail live WebSocket telemetry"
    )
    watch_parser.set_defaults(func=cmd_watch)

    args = parser.parse_args()
    args.func(args)


if __name__ == "__main__":
    main()
