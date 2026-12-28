from __future__ import annotations

import socket
from uuid import uuid4


def unique_consumer_id(prefix: str, role: str | None = None) -> str:
    parts = [prefix]
    if role:
        parts.append(role)
    parts.extend((socket.gethostname(), uuid4().hex[:8]))
    return "-".join(parts)
