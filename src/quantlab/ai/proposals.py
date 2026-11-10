"""Proposed-change workflow (AI-005): an assistant suggests, and only a person applies.

A proposal is an immutable JSON file holding the base sha256 of the target, the full new text, the unified
diff and
static checks. Assistants can create proposals and nothing else here; ``apply`` is called only from the
CLI, behind
a typed confirmation. It goes through ``StrategyWorkspace.write``, so a file edited since the proposal was
made is
refused. Only strategy files can be targeted, and changing one changes the strategy's version, so lifecycle
approvals (and with them paper deployments) no longer apply until the owner re-approves it.
"""

from __future__ import annotations

import ast
import difflib
import json
import re
import shutil
from dataclasses import dataclass
from pathlib import Path, PurePosixPath
from typing import Any

from sqlalchemy.orm import Session

from quantlab.core.audit import AuditLog
from quantlab.core.clock import Clock, SystemClock
from quantlab.core.ids import is_valid, new_id
from quantlab.strategies.registry import StrategyRegistry
from quantlab.strategies.workspace import StrategyWorkspace, WorkspaceError

STATIC_WARNINGS = (
    (
        re.compile(r"\b(subprocess|socket|requests|httpx|urllib|ctypes)\b"),
        "uses networking or process modules",
    ),
    (re.compile(r"\b(eval|exec|__import__)\s*\("), "runs dynamically built code"),
    (
        re.compile(r"\bos\.(system|popen|remove|unlink)\b|\bshutil\.rmtree\b"),
        "runs commands or deletes files",
    ),
)
MAX_RATIONALE = 4000


class ProposalError(RuntimeError):
    pass


@dataclass(frozen=True)
class Proposal:
    id: str
    created_at: str
    author: str
    strategy: str
    path: str
    base_sha256: str | None
    rationale: str
    content: str
    diff: str
    checks: dict[str, Any]
    status: str = "open"  # open | applied | rejected


def static_checks(path: str, content: str) -> dict[str, Any]:
    """Cheap checks shown to the reviewer. They do not prove the change is safe or correct."""
    syntax = None
    if path.endswith(".py"):
        try:
            ast.parse(content, filename=path)
        except SyntaxError as exc:
            syntax = f"line {exc.lineno}: {exc.msg}"
    return {"syntax_error": syntax, "warnings": [why for rx, why in STATIC_WARNINGS if rx.search(content)]}


class ProposalStore:
    def __init__(self, folder: Path, clock: Clock | None = None, audit: AuditLog | None = None) -> None:
        self._folder = folder
        self._clock = clock or SystemClock()
        self._audit = audit or AuditLog()

    def _path(self, proposal_id: str) -> Path:
        if not is_valid(proposal_id):
            raise ProposalError(f"invalid proposal id {proposal_id!r}")
        return self._folder / f"{proposal_id}.json"

    def create(
        self,
        session: Session,
        registry: StrategyRegistry,
        workspace: StrategyWorkspace,
        *,
        author: str,
        strategy_name: str,
        path: str,
        content: str,
        rationale: str,
    ) -> Proposal:
        strategy = registry.get(session, strategy_name)
        if strategy.archived:
            raise ProposalError(f"strategy {strategy_name!r} is archived")
        try:
            current = workspace.read(strategy, path)
            base, old = current.sha256, current.content
        except WorkspaceError as exc:
            if "not found" not in str(exc):
                raise
            base, old = None, ""
        if base is not None and old == content:
            raise ProposalError("the proposed text is identical to the current file")
        diff = "".join(
            difflib.unified_diff(
                old.splitlines(keepends=True), content.splitlines(keepends=True), f"a/{path}", f"b/{path}"
            )
        )
        proposal = Proposal(
            new_id(), self._clock.now().isoformat(), author, strategy_name, path, base,
            rationale[:MAX_RATIONALE], content, diff, static_checks(path, content),
        )  # fmt: skip
        self._folder.mkdir(parents=True, exist_ok=True)
        with self._path(proposal.id).open("x", encoding="utf-8") as f:
            json.dump(proposal.__dict__, f, indent=1)
        self._audit.record(
            session, actor_type="ai", actor=author, action="ai.proposal.create", target=strategy_name,
            details={"proposal": proposal.id, "path": path},
        )  # fmt: skip
        session.commit()
        return proposal

    def _resolution(self, proposal_id: str) -> Path:
        return self._folder / f"{proposal_id}.resolved.json"

    def get(self, proposal_id: str) -> Proposal:
        path = self._path(proposal_id)
        if not path.is_file():
            raise ProposalError(f"unknown proposal {proposal_id!r}")
        data = json.loads(path.read_text(encoding="utf-8"))
        resolution = self._resolution(proposal_id)
        if resolution.is_file():
            data["status"] = json.loads(resolution.read_text(encoding="utf-8"))["status"]
        return Proposal(**data)

    def list(self) -> list[Proposal]:
        if not self._folder.is_dir():
            return []
        ids = sorted((p.stem for p in self._folder.glob("*.json") if ".resolved" not in p.name), reverse=True)
        return [self.get(i) for i in ids]

    def sandbox(self, proposal: Proposal, strategy_dir: Path, *, accept_warnings: bool = False) -> Path:
        """A private copy of the strategy with the proposal applied, for a backtest of it. The original is
        untouched."""
        if proposal.status != "open":
            raise ProposalError(f"proposal {proposal.id} is already {proposal.status}")
        if proposal.checks.get("syntax_error"):
            raise ProposalError(f"proposal has a syntax error: {proposal.checks['syntax_error']}")
        if proposal.checks.get("warnings") and not accept_warnings:
            raise ProposalError(
                "the static checks flagged this code; it would run on this computer: "
                + "; ".join(proposal.checks["warnings"])
            )
        target = self._folder.parent / "sandbox" / proposal.id
        if target.exists():
            raise ProposalError(f"proposal {proposal.id} already has a sandbox ({target})")
        shutil.copytree(strategy_dir, target, ignore=shutil.ignore_patterns(".git", "__pycache__"))
        destination = target / PurePosixPath(proposal.path)
        destination.parent.mkdir(parents=True, exist_ok=True)
        destination.write_bytes(proposal.content.encode("utf-8"))
        return target

    def _resolve(self, proposal: Proposal, status: str, note: str) -> None:
        with self._resolution(proposal.id).open("x", encoding="utf-8") as f:
            json.dump({"status": status, "at": self._clock.now().isoformat(), "note": note}, f)

    def apply(
        self,
        session: Session,
        registry: StrategyRegistry,
        workspace: StrategyWorkspace,
        proposal_id: str,
        *,
        actor: str,
    ) -> Proposal:
        """A person's decision (CLI only). Refuses syntax errors and files changed since the proposal."""
        proposal = self.get(proposal_id)
        if proposal.status != "open":
            raise ProposalError(f"proposal {proposal_id} is already {proposal.status}")
        if proposal.checks.get("syntax_error"):
            raise ProposalError(f"proposal has a syntax error: {proposal.checks['syntax_error']}")
        strategy = registry.get(session, proposal.strategy)
        workspace.write(session, strategy, proposal.path, proposal.content, proposal.base_sha256, actor=actor)
        self._audit.record(
            session, actor_type="user", actor=actor, action="ai.proposal.apply", target=proposal.strategy,
            details={"proposal": proposal.id, "path": proposal.path},
        )  # fmt: skip
        session.commit()
        self._resolve(proposal, "applied", actor)
        return self.get(proposal_id)

    def reject(self, session: Session, proposal_id: str, *, actor: str, reason: str) -> Proposal:
        proposal = self.get(proposal_id)
        if proposal.status != "open":
            raise ProposalError(f"proposal {proposal_id} is already {proposal.status}")
        self._audit.record(
            session, actor_type="user", actor=actor, action="ai.proposal.reject", target=proposal.strategy,
            details={"proposal": proposal.id, "reason": reason[:500]},
        )  # fmt: skip
        session.commit()
        self._resolve(proposal, "rejected", reason[:500])
        return self.get(proposal_id)
