from __future__ import annotations

import os

import uvicorn

from titan.observability import configure_logging
from titan.sandbox import create_sandbox_app

configure_logging()

app = create_sandbox_app()


if __name__ == "__main__":
    uvicorn.run(
        app,
        host=os.environ.get("TITAN_SANDBOX_BIND", "0.0.0.0"),
        port=int(os.environ.get("PORT", "8081")),
    )
