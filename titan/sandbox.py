from __future__ import annotations

import asyncio
import hmac
import json
import logging
import os

from fastapi import Depends, FastAPI, Header, HTTPException, status
from pydantic import BaseModel

from .governance import SafetyViolation, validate_python_ast
from .tools import _run_python_docker

logger = logging.getLogger("titan.sandbox")

MAX_CODE_LENGTH = 100_000


class SandboxRequest(BaseModel):
    code: str

    def model_post_init(self, __context) -> None:
        if len(self.code) > MAX_CODE_LENGTH:
            raise ValueError(
                f"Code exceeds maximum length of {MAX_CODE_LENGTH}"
            )
        if not self.code.strip():
            raise ValueError("Code must not be empty")


def _validate_token_config() -> str:
    expected = os.environ.get("TITAN_SANDBOX_TOKEN", "")
    if len(expected) < 16:
        raise RuntimeError(
            "TITAN_SANDBOX_TOKEN must be at least 16 characters long"
        )
    return expected


def verify_sandbox_token(
    authorization: str | None = Header(default=None),
) -> None:
    expected = _validate_token_config()
    if not authorization or not authorization.startswith("Bearer "):
        raise HTTPException(
            status_code=status.HTTP_401_UNAUTHORIZED,
            detail="Invalid or missing bearer token",
        )
    token = authorization.removeprefix("Bearer ")
    if not hmac.compare_digest(token.encode(), expected.encode()):
        raise HTTPException(
            status_code=status.HTTP_401_UNAUTHORIZED,
            detail="Invalid or missing bearer token",
        )


def create_sandbox_app() -> FastAPI:
    app = FastAPI(title="TITAN Sandbox Runner", version="1.0.0")

    @app.on_event("startup")
    async def _startup() -> None:
        _validate_token_config()

    @app.get(
        "/health",
        dependencies=[Depends(verify_sandbox_token)],
        include_in_schema=False,
    )
    async def health() -> dict[str, str]:
        return {"status": "ok"}

    @app.post(
        "/execute", dependencies=[Depends(verify_sandbox_token)]
    )
    async def execute(request: SandboxRequest) -> dict[str, object]:
        try:
            validate_python_ast(request.code)
        except SafetyViolation as exc:
            raise HTTPException(
                status_code=status.HTTP_422_UNPROCESSABLE_ENTITY,
                detail=str(exc),
            ) from exc
        try:
            payload = json.loads(await _run_python_docker(request.code))
        except asyncio.TimeoutError as exc:
            raise HTTPException(
                status_code=status.HTTP_504_GATEWAY_TIMEOUT,
                detail="Sandbox execution timed out",
            ) from exc
        except Exception as exc:
            logger.exception("Sandbox execution failed")
            raise HTTPException(
                status_code=status.HTTP_500_INTERNAL_SERVER_ERROR,
                detail="Sandbox execution failed",
            ) from exc
        if not isinstance(payload, dict) or not isinstance(
            payload.get("exit_code"), int
        ):
            raise HTTPException(
                status_code=status.HTTP_500_INTERNAL_SERVER_ERROR,
                detail="Sandbox runner returned an invalid response",
            )
        return payload

    return app
