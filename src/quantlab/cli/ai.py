"""``quantlab ai`` — assistants, context search and the proposal review queue (AI-001..005)."""

from __future__ import annotations

import sys
from typing import Annotated, Any

import typer

from quantlab.ai.assistant import ROLES, AssistantError, ask
from quantlab.ai.context import ContextError
from quantlab.ai.gateway import GatewayError
from quantlab.ai.proposals import Proposal, ProposalError
from quantlab.ai.providers import ProviderError
from quantlab.bootstrap import AiNotConfigured
from quantlab.cli.common import HomeOpt, JsonOpt, context, emit_json, fail
from quantlab.strategies.workspace import ConflictError, WorkspaceError

ai_app = typer.Typer(no_args_is_help=True, help="AI assistants: read and propose only, audited.")
proposals_app = typer.Typer(no_args_is_help=True, help="Review changes proposed by assistants.")
ai_app.add_typer(proposals_app, name="proposals")

APPLY_PHRASE = "APPLY PROPOSAL"


@ai_app.command("status")
def status(home: HomeOpt = None) -> None:
    """Show the configured provider and every tool an assistant can use."""
    with context(home) as ctx:
        cfg = ctx.settings.ai
        typer.echo(f"provider   {cfg.provider}")
        typer.echo(f"model      {cfg.model or '(provider default)'}")
        typer.echo(f"api key    {'reference set' if cfg.api_key_ref else 'none'}")
        for tool in ctx.ai_gateway("status").tools():
            typer.echo(f"  [{tool.capability:<7}] {tool.name}")


@ai_app.command("ask")
def ask_command(
    question: str,
    home: HomeOpt = None,
    role: Annotated[str, typer.Option(help=f"One of: {', '.join(ROLES)}.")] = "general",
    max_turns: Annotated[int, typer.Option(help="Maximum model turns.")] = 8,
    as_json: JsonOpt = False,
) -> None:
    """Ask an assistant. Project context you allow is sent to the configured provider."""
    with context(home) as ctx:
        try:
            provider = ctx.ai_provider()
            gateway = ctx.ai_gateway(f"{provider.name}:{provider.model}")
            answer = ask(provider, gateway, question, role=role, max_turns=max_turns)
        except (AiNotConfigured, AssistantError, ProviderError, GatewayError) as exc:
            fail(str(exc))
    if as_json:
        emit_json(answer.__dict__)
        return
    typer.echo(answer.text)
    if answer.tool_calls:
        typer.echo(f"\n[tools used: {', '.join(answer.tool_calls)}]", err=True)
    if answer.stopped_early:
        typer.secho(
            f"[stopped after {answer.turns} turns; the answer may be incomplete]", err=True, fg="yellow"
        )


@ai_app.command("search")
def search(query: str, home: HomeOpt = None, limit: int = 8) -> None:
    """Search project context locally; no provider is contacted."""
    with context(home) as ctx:
        try:
            hits = ctx.ai_context().search(query, limit)
        except ContextError as exc:
            fail(str(exc))
    for hit in hits:
        typer.echo(f"{hit.score:>7.2f}  {hit.path}:{hit.line}")


def _line(p: Proposal) -> str:
    return f"{p.id}  {p.status:<9} {p.strategy}/{p.path}  by {p.author}"


@proposals_app.command("list")
def proposals_list(home: HomeOpt = None) -> None:
    """List proposals, newest first."""
    with context(home) as ctx:
        for proposal in ctx.ai_proposals().list():
            typer.echo(_line(proposal))


@proposals_app.command("show")
def proposals_show(proposal_id: str, home: HomeOpt = None) -> None:
    """Show the rationale, static checks and diff of a proposal."""
    with context(home) as ctx:
        try:
            p = ctx.ai_proposals().get(proposal_id)
        except ProposalError as exc:
            fail(str(exc))
    typer.echo(_line(p))
    typer.echo(f"\nrationale (written by the AI):\n{p.rationale}\n")
    typer.echo(f"syntax error: {p.checks['syntax_error'] or 'none'}")
    for warning in p.checks["warnings"]:
        typer.secho(f"warning: {warning}", fg=typer.colors.YELLOW)
    typer.echo("\n" + p.diff)


def backtest_proposal(ctx: Any, proposal_id: str, *, dataset: str | None, accept_warnings: bool) -> Any:
    """AI-005: run a proposal in a private copy of the strategy. The real strategy is not changed."""
    store = ctx.ai_proposals()
    proposal = store.get(proposal_id)
    with ctx.sessions() as session:
        strategy = ctx.registry.get(session, proposal.strategy)
        directory = strategy.directory
    sandbox = store.sandbox(proposal, directory, accept_warnings=accept_warnings)
    name = f"ai-proposal-{proposal.id.lower()}"[:64]
    with ctx.sessions() as session:
        ctx.registry.register(session, name, sandbox, actor="owner")
        session.commit()
    return ctx.backtests().run(name, dataset=dataset)


@proposals_app.command("test")
def proposals_test(
    proposal_id: str,
    home: HomeOpt = None,
    dataset: Annotated[
        str | None, typer.Option(help="Dataset to run on (default: engine sample data).")
    ] = None,
    accept_warnings: Annotated[
        bool, typer.Option(help="Run even if the static checks flagged the code.")
    ] = False,
) -> None:
    """Backtest a proposal in a private copy. It runs AI-written code on this computer: read the diff
    first."""
    if not (sys.stdin.isatty() and sys.stdout.isatty()):
        fail("running a proposal needs a person at an interactive terminal")
    with context(home) as ctx:
        try:
            run = backtest_proposal(ctx, proposal_id, dataset=dataset, accept_warnings=accept_warnings)
        except ProposalError as exc:
            fail(str(exc))
    typer.echo(f"run {run.id}: {run.status}. See `quantlab backtest show {run.id}`")


@proposals_app.command("apply")
def proposals_apply(proposal_id: str, home: HomeOpt = None) -> None:
    """Apply a proposal after reviewing it. Interactive terminal and typed phrase required."""
    if not (sys.stdin.isatty() and sys.stdout.isatty()):
        fail("applying a proposal needs a person at an interactive terminal")
    with context(home) as ctx:
        store = ctx.ai_proposals()
        try:
            p = store.get(proposal_id)
            typer.echo(p.diff)
            typer.echo("Static checks do not prove this change is safe or correct; review the diff above.")
            if typer.prompt(f"Type {APPLY_PHRASE} to apply") != APPLY_PHRASE:
                fail("not applied")
            with ctx.sessions() as session:
                done = store.apply(session, ctx.registry, ctx.workspace, proposal_id, actor="owner")
        except (ProposalError, ConflictError, WorkspaceError) as exc:
            fail(str(exc))
    typer.echo("applied: " + _line(done))
    typer.echo("note: the strategy's files changed, so earlier lifecycle approvals no longer apply to it.")


@proposals_app.command("reject")
def proposals_reject(proposal_id: str, reason: str, home: HomeOpt = None) -> None:
    """Reject a proposal; it stays on record."""
    with context(home) as ctx, ctx.sessions() as session:
        try:
            done = ctx.ai_proposals().reject(session, proposal_id, actor="owner", reason=reason)
        except ProposalError as exc:
            fail(str(exc))
    typer.echo("rejected: " + _line(done))
