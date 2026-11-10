"""``quantlab live`` — real-money trading, off by default (LIVE-003/004, DEC-0042).

Activating, placing or cancelling orders and changing the passphrase or the book need a person at an
interactive
terminal and typed confirmation.
"""

from __future__ import annotations

import sys
from collections.abc import Callable
from dataclasses import asdict
from typing import Annotated, Any

import typer

from quantlab.cli.common import HomeOpt, JsonOpt, context, emit_json, fail
from quantlab.live.service import LiveError, confirmation_phrase

live_app = typer.Typer(no_args_is_help=True, help="LIVE trading with real money. Off by default.")
ReasonOpt = Annotated[str, typer.Option(help="Recorded in the audit log.")]


def _person() -> None:
    if not (sys.stdin.isatty() and sys.stdout.isatty()):
        fail("this command needs a person at an interactive terminal")


@live_app.command("status")
def status(home: HomeOpt = None, as_json: JsonOpt = False) -> None:
    """Whether live trading is configured and active. Never contacts a broker."""
    with context(home) as ctx:
        current = ctx.live().status()
    if as_json:
        emit_json(asdict(current))
        return
    typer.secho(
        f"[LIVE ACTIVE until {current.expires_at}]"
        if current.active
        else f"live trading inactive: {current.reason}",
        fg=typer.colors.RED if current.active else None,
    )


@live_app.command("set-passphrase")
def set_passphrase(home: HomeOpt = None) -> None:
    """Set the activation passphrase. Only a salted hash is stored."""
    _person()
    first = typer.prompt("New activation passphrase", hide_input=True)
    if typer.prompt("Repeat it", hide_input=True) != first:
        fail("the two entries differ")
    with context(home) as ctx:
        ctx.live().set_passphrase(first, actor="owner")
    typer.echo("activation passphrase set")


@live_app.command("check")
def check(home: HomeOpt = None) -> None:
    """Run every safety gate (reads the broker, places nothing, activates nothing)."""
    with context(home) as ctx:
        gates = ctx.live().check()
    for gate in gates:
        typer.secho(
            f"{'ok  ' if gate.ok else 'FAIL'} {gate.name:<20} {gate.detail}",
            fg=None if gate.ok else typer.colors.RED,
        )
    if not all(g.ok for g in gates):
        raise typer.Exit(1)


@live_app.command("activate")
def activate(
    hours: Annotated[float, typer.Option(help="How long the activation lasts.")] = 1.0,
    home: HomeOpt = None,
) -> None:
    """Allow live orders for a limited time. Every gate must pass. Real money from this point."""
    _person()
    with context(home) as ctx:
        service = ctx.live()
        account = service.account
        if account is None:
            fail("set [live] ibkr_account in quantlab.toml first")
        typer.secho("This allows orders with REAL MONEY.", fg=typer.colors.RED, bold=True)
        passphrase = typer.prompt("Activation passphrase", hide_input=True)
        typed = typer.prompt(f"Type exactly: {confirmation_phrase(account)}")
        current = service.activate(passphrase=passphrase, confirmation=typed, hours=hours, actor="owner")
    typer.secho(f"[LIVE ACTIVE until {current.expires_at}]", fg=typer.colors.RED, bold=True)
    typer.echo("Run `quantlab live supervise`: it cancels working orders when the activation ends.")


@live_app.command("deactivate")
def deactivate(reason: ReasonOpt = "owner", home: HomeOpt = None) -> None:
    """End the activation at once. Working orders stay until cancelled (`live cancel-all`, or the
    supervisor)."""
    with context(home) as ctx:
        current = ctx.live().deactivate(actor="owner", reason=reason)
    typer.echo(f"live trading inactive: {current.reason}")


@live_app.command("reconcile")
def reconcile(home: HomeOpt = None, as_json: JsonOpt = False) -> None:
    """Compare with the broker. Any difference engages the kill switch; nothing is resubmitted."""
    with context(home) as ctx:
        report, found = ctx.live().recover(actor="owner")
    data = {"clean": not found, "differences": found, "cash_difference": report.cash_difference}
    if as_json:
        emit_json(data)
    else:
        typer.echo(f"[LIVE] {data}")
    if found:
        raise typer.Exit(1)


@live_app.command("adjust-cash")
def adjust_cash(amount: float, reason: ReasonOpt, home: HomeOpt = None) -> None:
    """Record a deposit (+), withdrawal (-), dividend or fee, so the book matches the broker."""
    _person()
    phrase = f"ADJUST CASH {amount}"
    if typer.prompt(f"Type exactly: {phrase}") != phrase:
        fail("not recorded")
    with context(home) as ctx:
        ctx.live().adjust_cash(amount, actor="owner", reason=reason)
    typer.echo("recorded")


@live_app.command("acknowledge-anomalies")
def acknowledge_anomalies(reason: ReasonOpt, home: HomeOpt = None) -> None:
    """After investigating, stop past anomalies from blocking activation and orders."""
    _person()
    with context(home) as ctx:
        ctx.live().acknowledge_anomalies(actor="owner", reason=reason)
    typer.echo("acknowledged")


def _live_oms(ctx: Any) -> Any:
    try:
        return ctx.live().oms()
    except LiveError as exc:
        fail(str(exc))


@live_app.command("positions")
def positions(home: HomeOpt = None, as_json: JsonOpt = False) -> None:
    """The confirmed live book, from broker fills only."""
    with context(home) as ctx, ctx.sessions() as session:
        oms = _live_oms(ctx)
        oms.process_events()
        book = oms.book(session)
        snap = book.snapshot(oms.marks([s for s, p in book.positions.items() if p.quantity]))
    if as_json:
        emit_json(snap)
        return
    typer.echo(f"[LIVE] cash {snap['cash']:,.2f}  equity {snap['equity']}")
    for p in snap["positions"]:
        typer.echo(f"  {p['symbol']:<8} {p['quantity']:>10} avg {p['average_price']:.4f}")


@live_app.command("supervise")
def supervise(
    ticks: Annotated[int | None, typer.Option(help="Stop after this many ticks.")] = None,
    home: HomeOpt = None,
) -> None:
    """Keep the live account in step with the broker. Never sends orders; any difference engages the kill
    switch.

    Working orders are cancelled when the activation has ended.
    """
    from quantlab.core.filelock import LockHeld

    with context(home) as ctx:
        service = ctx.live(ctx.settings.live.supervisor_client_id)
        supervisor = ctx.live_supervisor()
        alerter = ctx.alerter()
        status_file = supervisor.status_file
        after_tick = _after_tick(
            service,
            supervisor,
            alerter,
            ctx.cancel_live_orders,
            lambda: ctx.health(supervisor_file=status_file),
        )
        try:
            supervisor.run(max_ticks=ticks, after_tick=after_tick)
        except LockHeld:
            fail("a live supervisor is already running")
        except KeyboardInterrupt:
            typer.echo("supervisor stopped")


def _after_tick(
    service: Any, supervisor: Any, alerter: Any, cancel: Callable[[str], Any], health: Callable[[], Any]
) -> Callable[[], None]:
    """What runs after each tick. A failed cancel is alerted, and never stops the health checks."""
    seen = [supervisor.status.differences_seen]

    def step() -> None:
        problems = []
        try:
            left = service.cancel_if_inactive(supervisor.oms, cancel) or {}
        except Exception as exc:
            problems.append(
                f"orders could not be cancelled after the activation ended ({exc}). CHECK TWS NOW"
            )
        else:
            still = {k: v for k, v in left.items() if not v.startswith("left alone")}
            if still:
                problems.append(
                    f"orders may still be working after the activation ended: {still}. CHECK TWS NOW"
                )
        if supervisor.status.differences_seen != seen[0]:
            seen[0] = supervisor.status.differences_seen
            problems.append(f"new difference with the broker: {supervisor.status.last_reconcile_summary}")
        for text in problems:
            typer.secho(f"[LIVE] alert: {alerter.notify('live supervisor', text).text}", fg=typer.colors.RED)
        for alert in alerter.update(health()):
            typer.secho(f"[LIVE] alert: {alert}", fg=typer.colors.RED)

    return step


@live_app.command("order")
def order(
    symbol: str,
    side: Annotated[str, typer.Argument(help="buy | sell")],
    quantity: float,
    key: Annotated[str, typer.Option(help="Idempotency key: the same key never creates a second order.")],
    limit_price: Annotated[float, typer.Option(help="Limit price. Live orders are DAY limit orders only.")],
    home: HomeOpt = None,
) -> None:
    """Place one REAL-MONEY DAY limit order: recovers first, then the risk gate decides."""
    from quantlab.oms.service import OMSError, OrderRequest, OrderType, Side, TimeInForce

    _person()
    try:
        request = OrderRequest(
            key,
            symbol,
            Side(side),
            quantity,
            OrderType.LIMIT,
            limit_price,
            None,
            TimeInForce.DAY,
            "cli:owner:live",
        )
    except ValueError as exc:
        fail(str(exc))
    phrase = f"{side.upper()} {quantity} {symbol.upper()} AT {limit_price}"  # exact values, never rounded
    with context(home) as ctx:
        service = ctx.live()
        current = service.status()
        if not current.active:
            fail(f"live trading inactive: {current.reason}")
        # Asked before connecting: waiting for a person must not hold the client id the kill switch needs.
        typer.secho(f"REAL MONEY: {phrase}", fg=typer.colors.RED, bold=True)
        if typer.prompt(f"Type exactly: {phrase}") != phrase:
            fail("not sent")
        _, found = service.recover(actor="owner")
        if found:
            fail(
                f"the broker and QuantLab differ, so the kill switch is engaged and nothing was sent: {found}"
            )
        oms = service.oms()
        try:
            result = oms.submit(request)
        except OMSError as exc:
            fail(str(exc))
    if result.order.account != oms.account:
        fail(
            f"key {key!r} already belongs to a {result.order.mode} order in another account; nothing was sent"
        )
    if result.duplicate:
        typer.secho(
            f"[LIVE] key already used: order {result.order.id} ({result.state.value}); nothing was sent",
            fg=typer.colors.YELLOW,
        )
        return
    typer.secho(f"[LIVE] order {result.order.id}  {result.state.value}", fg=typer.colors.RED)
    for reason in result.decision.reasons if result.decision and not result.decision.approved else []:
        typer.secho(f"  risk: {reason}", fg=typer.colors.RED)
    if result.state.value in ("RISK_REJECTED", "REJECTED"):
        raise typer.Exit(1)


@live_app.command("cancel")
def cancel(order_id: str, home: HomeOpt = None) -> None:
    """Cancel one live order. Possible with or without an activation."""
    _person()
    with context(home) as ctx:
        state = _live_oms(ctx).cancel(order_id)
    typer.echo(f"[LIVE] {order_id}  {state.value}")


@live_app.command("cancel-all")
def cancel_all(reason: ReasonOpt, home: HomeOpt = None) -> None:
    """Cancel QuantLab's own open live orders. Orders placed by hand are left alone and listed. Never
    flattens positions."""
    _person()
    with context(home) as ctx:
        left = ctx.cancel_live_orders(reason)
    if left is None:
        fail("this live account has never been activated")
    typer.echo("[LIVE] cancel requested for QuantLab's open orders")
    still = {k: v for k, v in left.items() if not v.startswith("left alone")}
    for key in sorted(set(left) - set(still)):
        typer.echo(f"  not cancelled, placed outside QuantLab: {key}")
    if still:
        typer.secho(f"STILL WORKING: {still}. Check them in TWS now.", fg=typer.colors.RED)
        raise typer.Exit(1)
