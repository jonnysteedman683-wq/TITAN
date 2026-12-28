from __future__ import annotations

import json
import logging
import os
from typing import Any

import httpx

from .observability import instrument_llm

logger = logging.getLogger("titan.llm")

DECISION_INSTRUCTION = """You are an autonomous worker inside the TITAN multi-agent framework. Respond with EXACTLY ONE JSON object matching one of these two schemas (no prose outside JSON):
1) Call a tool: {"action": "tool", "name": "<tool_name>", "args": {<tool_args>}}
2) Finish the task: {"action": "final", "content": "<concise final answer>"}
"""


def _validate_decision(value: dict[str, Any]) -> dict[str, Any]:
    action = value.get("action")
    if action == "final" and isinstance(value.get("content"), str):
        return value
    if (
        action == "tool"
        and isinstance(value.get("name"), str)
        and isinstance(value.get("args"), dict)
    ):
        return value
    raise ValueError(f"Model response has an invalid TITAN action: {value!r}")


def _extract_json_object(text: str) -> dict[str, Any]:
    cleaned = text.strip()
    try:
        parsed = json.loads(cleaned)
        if isinstance(parsed, dict):
            return _validate_decision(parsed)
    except json.JSONDecodeError:
        pass
    decoder = json.JSONDecoder()
    for index, character in enumerate(cleaned):
        if character != "{":
            continue
        try:
            parsed, _end = decoder.raw_decode(cleaned[index:])
        except json.JSONDecodeError:
            continue
        if isinstance(parsed, dict):
            return _validate_decision(parsed)
    raise ValueError(
        f"Model response did not contain a valid TITAN JSON action: {cleaned[:200]!r}"
    )


def _format_transcript(
    history: list[dict[str, Any]], tools: list[dict[str, Any]]
) -> str:
    tools_text = json.dumps(tools, indent=2) if tools else "[]"
    history_text = json.dumps(history, indent=2, default=str)
    return (
        f"Available tools:\n{tools_text}\n\n"
        f"Execution history:\n{history_text}\n\n"
        "Return the next single JSON action object."
    )


class GeminiLLMProvider:
    def __init__(
        self,
        api_key: str,
        model: str = "gemini-2.5-flash",
        base_url: str = "https://generativelanguage.googleapis.com/v1beta",
        timeout_s: float = 60.0,
        temperature: float = 0.2,
    ) -> None:
        if not api_key:
            raise ValueError("A Gemini API key is required.")
        self.api_key = api_key
        self.model = model
        self.base_url = base_url.rstrip("/")
        self.temperature = temperature
        self._client = httpx.AsyncClient(timeout=timeout_s)

    async def aclose(self) -> None:
        await self._client.aclose()

    @instrument_llm
    async def decide(
        self,
        system_prompt: str,
        history: list[dict[str, Any]],
        tools: list[dict[str, Any]],
    ) -> dict[str, Any]:
        url = f"{self.base_url}/models/{self.model}:generateContent"
        payload = {
            "system_instruction": {
                "parts": [
                    {"text": f"{system_prompt}\n\n{DECISION_INSTRUCTION}"}
                ]
            },
            "contents": [
                {
                    "role": "user",
                    "parts": [{"text": _format_transcript(history, tools)}],
                }
            ],
            "generationConfig": {
                "temperature": self.temperature,
                "responseMimeType": "application/json",
            },
        }
        response = await self._client.post(
            url, params={"key": self.api_key}, json=payload
        )
        response.raise_for_status()
        data = response.json()
        candidates = data.get("candidates") or []
        if not candidates:
            raise RuntimeError("Gemini returned no candidates.")
        parts = candidates[0].get("content", {}).get("parts") or []
        raw_text = "".join(part.get("text", "") for part in parts)
        return _extract_json_object(raw_text)


class OpenAICompatLLMProvider:
    def __init__(
        self,
        base_url: str = "http://host.docker.internal:11434/v1",
        model: str = "qwen2.5-coder:7b",
        api_key: str = "local-unused",
        timeout_s: float = 120.0,
        temperature: float = 0.2,
    ) -> None:
        self.base_url = base_url.rstrip("/")
        self.model = model
        self.api_key = api_key
        self.temperature = temperature
        self._client = httpx.AsyncClient(
            timeout=timeout_s,
            headers={"Authorization": f"Bearer {self.api_key}"},
        )

    async def aclose(self) -> None:
        await self._client.aclose()

    @instrument_llm
    async def decide(
        self,
        system_prompt: str,
        history: list[dict[str, Any]],
        tools: list[dict[str, Any]],
    ) -> dict[str, Any]:
        url = f"{self.base_url}/chat/completions"
        payload: dict[str, Any] = {
            "model": self.model,
            "temperature": self.temperature,
            "response_format": {"type": "json_object"},
            "messages": [
                {
                    "role": "system",
                    "content": f"{system_prompt}\n\n{DECISION_INSTRUCTION}",
                },
                {
                    "role": "user",
                    "content": _format_transcript(history, tools),
                },
            ],
        }
        response = await self._client.post(url, json=payload)
        response.raise_for_status()
        data = response.json()
        raw_text = data["choices"][0]["message"]["content"]
        return _extract_json_object(raw_text)


class FallbackLLMProvider:
    def __init__(self, primary: Any, secondary: Any) -> None:
        self.primary = primary
        self.secondary = secondary

    async def aclose(self) -> None:
        for provider in (self.primary, self.secondary):
            if hasattr(provider, "aclose"):
                await provider.aclose()

    @instrument_llm
    async def decide(
        self,
        system_prompt: str,
        history: list[dict[str, Any]],
        tools: list[dict[str, Any]],
    ) -> dict[str, Any]:
        try:
            return await self.primary.decide(system_prompt, history, tools)
        except Exception as exc:
            logger.warning(
                "Primary LLM provider failed (%s); falling back to secondary",
                type(exc).__name__,
            )
            return await self.secondary.decide(system_prompt, history, tools)


def _make_single_provider(name: str) -> Any:
    key = name.strip().lower()
    if key == "gemini":
        api_key = os.environ.get("GEMINI_API_KEY", "")
        if not api_key:
            raise ValueError(
                "GEMINI_API_KEY is required when using the 'gemini' provider."
            )
        return GeminiLLMProvider(
            api_key=api_key,
            model=os.environ.get("GEMINI_MODEL", "gemini-2.5-flash"),
        )
    if key in {"openai", "local", "ollama", "vllm"}:
        return OpenAICompatLLMProvider(
            base_url=os.environ.get(
                "OPENAI_BASE_URL", "http://host.docker.internal:11434/v1"
            ),
            model=os.environ.get("OPENAI_MODEL", "qwen2.5-coder:7b"),
            api_key=os.environ.get("OPENAI_API_KEY", "local-unused"),
        )
    raise ValueError(f"Unsupported TITAN_LLM_PROVIDER: {name!r}")


def build_llm_provider() -> Any:
    primary_name = os.environ.get("TITAN_LLM_PROVIDER", "gemini")
    fallback_name = os.environ.get("TITAN_LLM_FALLBACK", "").strip()
    primary = _make_single_provider(primary_name)
    if not fallback_name or fallback_name.lower() == primary_name.lower():
        return primary
    return FallbackLLMProvider(
        primary=primary,
        secondary=_make_single_provider(fallback_name),
    )
