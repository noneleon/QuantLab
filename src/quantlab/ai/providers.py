"""Provider abstraction (AI-001): Anthropic, OpenAI and a local Ollama behind one small interface.

Plain HTTP via httpx, so no vendor SDK is required and tests run on a mock transport. Conversation messages
are
provider-neutral dictionaries:

    {"role": "user", "content": "..."}
    {"role": "assistant", "content": "...", "tool_calls": [ToolCall, ...]}
    {"role": "tool", "tool_call_id": "...", "name": "...", "content": "..."}

Error messages never include the API key or the request body.
"""

from __future__ import annotations

import json
from collections.abc import Mapping, Sequence
from dataclasses import dataclass, field
from typing import Any, Protocol

import httpx
from pydantic import SecretStr

ANTHROPIC_URL = "https://api.anthropic.com/v1/messages"
ANTHROPIC_VERSION = "2023-06-01"
OPENAI_URL = "https://api.openai.com/v1/chat/completions"
DEFAULT_ANTHROPIC_MODEL = "claude-opus-5-5"
MAX_TOKENS = 4096
TIMEOUT_S = 180.0


class ProviderError(RuntimeError):
    pass


@dataclass(frozen=True)
class ToolCall:
    id: str
    name: str
    arguments: dict[str, Any]


@dataclass(frozen=True)
class ChatResponse:
    text: str
    tool_calls: tuple[ToolCall, ...] = ()
    usage: dict[str, int] = field(default_factory=dict)


Message = Mapping[str, Any]
ToolSpec = Mapping[str, Any]  # {"name", "description", "parameters": JSON schema}


class Provider(Protocol):
    name: str
    model: str

    def chat(self, system: str, messages: Sequence[Message], tools: Sequence[ToolSpec]) -> ChatResponse: ...


def _post(client: httpx.Client, url: str, headers: dict[str, str], body: dict[str, Any], who: str) -> Any:
    try:
        response = client.post(url, headers=headers, json=body)
    except httpx.HTTPError as exc:  # the exception text can contain the URL, never the headers
        raise ProviderError(f"{who}: request failed ({type(exc).__name__})") from None
    if response.status_code != 200:
        raise ProviderError(f"{who}: HTTP {response.status_code}: {response.text[:300]}")
    try:
        return response.json()
    except ValueError:
        raise ProviderError(f"{who}: the response was not JSON") from None


def _parse_arguments(raw: Any, who: str) -> dict[str, Any]:
    if isinstance(raw, dict):
        return raw
    try:
        parsed = json.loads(raw or "{}")
    except (TypeError, ValueError):
        raise ProviderError(f"{who}: tool arguments were not valid JSON") from None
    if not isinstance(parsed, dict):
        raise ProviderError(f"{who}: tool arguments were not an object")
    return parsed


class AnthropicProvider:
    name = "anthropic"

    def __init__(
        self, api_key: SecretStr, model: str | None = None, *, transport: httpx.BaseTransport | None = None
    ) -> None:
        self.model = model or DEFAULT_ANTHROPIC_MODEL
        self._key = api_key
        self._client = httpx.Client(transport=transport, timeout=TIMEOUT_S)

    @staticmethod
    def _messages(messages: Sequence[Message]) -> list[dict[str, Any]]:
        out: list[dict[str, Any]] = []
        for m in messages:
            if m["role"] == "tool":
                block = {"type": "tool_result", "tool_use_id": m["tool_call_id"], "content": m["content"]}
                if out and out[-1]["role"] == "user" and isinstance(out[-1]["content"], list):
                    out[-1]["content"].append(block)  # results of one turn travel in one user message
                else:
                    out.append({"role": "user", "content": [block]})
            elif m["role"] == "assistant" and m.get("tool_calls"):
                blocks: list[dict[str, Any]] = (
                    [{"type": "text", "text": m["content"]}] if m.get("content") else []
                )
                blocks += [
                    {"type": "tool_use", "id": c.id, "name": c.name, "input": c.arguments}
                    for c in m["tool_calls"]
                ]
                out.append({"role": "assistant", "content": blocks})
            else:
                out.append({"role": m["role"], "content": m["content"]})
        return out

    def chat(self, system: str, messages: Sequence[Message], tools: Sequence[ToolSpec]) -> ChatResponse:
        body: dict[str, Any] = {
            "model": self.model,
            "max_tokens": MAX_TOKENS,
            "system": system,
            "messages": self._messages(messages),
        }
        if tools:
            body["tools"] = [
                {"name": t["name"], "description": t["description"], "input_schema": t["parameters"]}
                for t in tools
            ]
        headers = {"x-api-key": self._key.get_secret_value(), "anthropic-version": ANTHROPIC_VERSION}
        data = _post(self._client, ANTHROPIC_URL, headers, body, "anthropic")
        blocks = data.get("content") or []
        text = "".join(b.get("text", "") for b in blocks if b.get("type") == "text")
        calls = tuple(
            ToolCall(b["id"], b["name"], _parse_arguments(b.get("input"), "anthropic"))
            for b in blocks
            if b.get("type") == "tool_use"
        )
        return ChatResponse(text, calls, dict(data.get("usage") or {}))


def _openai_messages(system: str, messages: Sequence[Message]) -> list[dict[str, Any]]:
    out: list[dict[str, Any]] = [{"role": "system", "content": system}]
    for m in messages:
        if m["role"] == "tool":
            out.append({"role": "tool", "tool_call_id": m["tool_call_id"], "content": m["content"]})
        elif m["role"] == "assistant" and m.get("tool_calls"):
            out.append(
                {
                    "role": "assistant",
                    "content": m.get("content") or "",
                    "tool_calls": [
                        {
                            "id": c.id,
                            "type": "function",
                            "function": {"name": c.name, "arguments": json.dumps(c.arguments)},
                        }
                        for c in m["tool_calls"]
                    ],
                }
            )
        else:
            out.append({"role": m["role"], "content": m["content"]})
    return out


def _openai_tools(tools: Sequence[ToolSpec]) -> list[dict[str, Any]]:
    return [
        {
            "type": "function",
            "function": {"name": t["name"], "description": t["description"], "parameters": t["parameters"]},
        }
        for t in tools
    ]


class OpenAIProvider:
    name = "openai"

    def __init__(
        self, api_key: SecretStr, model: str, *, transport: httpx.BaseTransport | None = None
    ) -> None:
        self.model = model
        self._key = api_key
        self._client = httpx.Client(transport=transport, timeout=TIMEOUT_S)

    def chat(self, system: str, messages: Sequence[Message], tools: Sequence[ToolSpec]) -> ChatResponse:
        body: dict[str, Any] = {"model": self.model, "messages": _openai_messages(system, messages)}
        if tools:
            body["tools"] = _openai_tools(tools)
        headers = {"Authorization": f"Bearer {self._key.get_secret_value()}"}
        data = _post(self._client, OPENAI_URL, headers, body, "openai")
        try:
            message = data["choices"][0]["message"]
        except (KeyError, IndexError, TypeError):
            raise ProviderError("openai: unexpected response shape") from None
        calls = tuple(
            ToolCall(
                c["id"], c["function"]["name"], _parse_arguments(c["function"].get("arguments"), "openai")
            )
            for c in message.get("tool_calls") or []
        )
        return ChatResponse(message.get("content") or "", calls, dict(data.get("usage") or {}))


class OllamaProvider:
    """A local Ollama server: nothing leaves the machine."""

    name = "ollama"

    def __init__(self, base_url: str, model: str, *, transport: httpx.BaseTransport | None = None) -> None:
        self.model = model
        self._url = base_url.rstrip("/") + "/api/chat"
        self._client = httpx.Client(transport=transport, timeout=TIMEOUT_S)

    def chat(self, system: str, messages: Sequence[Message], tools: Sequence[ToolSpec]) -> ChatResponse:
        body: dict[str, Any] = {
            "model": self.model,
            "stream": False,
            "messages": _openai_messages(system, messages),
        }
        if tools:
            body["tools"] = _openai_tools(tools)
        data = _post(self._client, self._url, {}, body, "ollama")
        message = data.get("message") or {}
        calls = tuple(
            ToolCall(
                f"call-{i}", c["function"]["name"], _parse_arguments(c["function"].get("arguments"), "ollama")
            )
            for i, c in enumerate(message.get("tool_calls") or [])
        )
        return ChatResponse(message.get("content") or "", calls, {})
