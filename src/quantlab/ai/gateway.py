"""Permissioned tool gateway (AI-002, SEC-005).

The only way an assistant touches the platform. Tools carry a capability, and only ``read`` and ``propose``
exist:
there is no capability under which a trading, credential, risk or delete tool could be registered.
Registration
also refuses names that look like one. Every call, allowed or refused, is written to the audit log with
``actor_type="ai"``. Tool output is redacted and truncated, and handler errors go back to the model as text.
"""

from __future__ import annotations

import hashlib
import json
import re
from collections.abc import Callable, Mapping
from dataclasses import dataclass
from typing import Any, Literal

from sqlalchemy.orm import Session, sessionmaker

from quantlab.core.audit import AuditLog
from quantlab.core.logging import redact_text

Capability = Literal["read", "propose"]
ALLOWED_CAPABILITIES: frozenset[str] = frozenset({"read", "propose"})
FORBIDDEN_NAME = re.compile(
    r"(order|trade|trading|broker|kill.?switch|secret|credential|password|token|risk.?limit|deploy|live|"
    r"delete|remove|drop|shell|exec|disengage)",
    re.IGNORECASE,
)
MAX_RESULT_CHARS = 20_000
_TYPES: dict[str, type | tuple[type, ...]] = {
    "string": str,
    "integer": int,
    "number": (int, float),
    "boolean": bool,
}


class GatewayError(RuntimeError):
    pass


@dataclass(frozen=True)
class Tool:
    name: str
    capability: Capability
    description: str
    parameters: Mapping[str, Any]  # JSON schema: {"type": "object", "properties": ..., "required": [...]}
    handler: Callable[..., Any]

    def spec(self) -> dict[str, Any]:
        return {"name": self.name, "description": self.description, "parameters": dict(self.parameters)}


def _validate(tool: Tool, arguments: Mapping[str, Any]) -> str | None:
    properties = tool.parameters.get("properties", {})
    unknown = sorted(set(arguments) - set(properties))
    if unknown:
        return f"unknown arguments: {unknown}"
    missing = sorted(set(tool.parameters.get("required", [])) - set(arguments))
    if missing:
        return f"missing arguments: {missing}"
    for name, value in arguments.items():
        expected = _TYPES.get(properties[name].get("type", ""))
        if expected is None:
            continue
        if not isinstance(value, expected) or (isinstance(value, bool) and expected is not bool):
            return f"argument {name!r} must be {properties[name]['type']}"
    return None


class ToolGateway:
    def __init__(self, sessions: sessionmaker[Session], actor: str, audit: AuditLog | None = None) -> None:
        self._sessions = sessions
        self._actor = actor
        self._audit = audit or AuditLog()
        self._tools: dict[str, Tool] = {}

    def register(self, tool: Tool) -> None:
        if tool.capability not in ALLOWED_CAPABILITIES:
            raise GatewayError(f"capability {tool.capability!r} does not exist for AI tools")
        if FORBIDDEN_NAME.search(tool.name):
            raise GatewayError(f"tool name {tool.name!r} is not allowed through the AI gateway")
        if tool.name in self._tools:
            raise GatewayError(f"tool {tool.name!r} is already registered")
        self._tools[tool.name] = tool

    def specs(self) -> list[dict[str, Any]]:
        return [t.spec() for t in self._tools.values()]

    def tools(self) -> list[Tool]:
        return list(self._tools.values())

    def _record(self, name: str, arguments: Mapping[str, Any], outcome: str, size: int = 0) -> None:
        encoded = json.dumps(arguments, sort_keys=True, default=str)
        with self._sessions() as session:
            self._audit.record(
                session,
                actor_type="ai",
                actor=self._actor,
                action=f"ai.tool.{outcome}",
                target=name[:80],
                details={
                    "arguments_sha256": hashlib.sha256(encoded.encode()).hexdigest(),
                    "arguments_preview": redact_text(encoded[:300]),
                    "result_chars": size,
                },
            )
            session.commit()

    def call(self, name: str, arguments: Mapping[str, Any]) -> str:
        """Run a tool; the returned text is what the model sees, including refusals and errors."""
        tool = self._tools.get(name)
        if tool is None:
            self._record(name, arguments, "refused")
            return f"error: there is no tool named {name!r}"
        problem = _validate(tool, arguments)
        if problem:
            self._record(name, arguments, "refused")
            return f"error: {problem}"
        try:
            result = tool.handler(**arguments)
        except Exception as exc:  # the model gets the message and can correct itself
            self._record(name, arguments, "failed")
            return f"error: {type(exc).__name__}: {redact_text(str(exc))[:500]}"
        text = result if isinstance(result, str) else json.dumps(result, indent=1, default=str)
        text = redact_text(text)
        truncated = len(text) > MAX_RESULT_CHARS
        self._record(name, arguments, "allowed", len(text))
        return text[:MAX_RESULT_CHARS] + ("\n[truncated]" if truncated else "")
