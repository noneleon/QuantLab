"""Check the IBKR trading client against a real TWS / IB Gateway **paper** login (BRK-003, KI-0075, KI-0095).

Everything QuantLab assumes about IBKR was learned from documentation and a fake client. This runs the same
client calls against a real gateway and reports, fact by fact, what the gateway does:

* read-only by default: connection, account ids, cash, positions, open orders, executions;
* with ``place_orders``: one resting order of 1 share (a buy limit far below the market, so it cannot fill),
  seen and cancelled from a second client id, the questions the live path depends on;
* with ``fill``: 1 share bought at market and sold again, for execution and commission reports.

It refuses anything that is not a paper login: the live port, or any account id that does not start with
"DU". Orders it places carry the reference prefix ``qlcheck-`` and are cancelled again in every outcome.
It never goes through the OMS: it tests the client the OMS is built on, on a paper account, and records
nothing in QuantLab's books. Run it from ``quantlab paper ibkr-check``.
"""

from __future__ import annotations

import contextlib
from collections.abc import Callable
from dataclasses import dataclass

from quantlab.brokers.base import BrokerOrder, OrderType, Side, TimeInForce
from quantlab.brokers.ibkr import IBTradingClient

PREFIX = "qlcheck-"
TWS_LIVE_PORTS = frozenset({7496, 4001})  # IBKR's default live ports, refused whatever the configuration says
WORKING = frozenset({"PreSubmitted", "Submitted"})  # the gateway has the order
# Not yet acknowledged by the gateway. Seen on a real TWS: an order it refuses to take (read-only API, a
# confirmation dialog) stays "ApiPending" with permId 0. It may still be cancellable, so it is cleaned up too.
UNCONFIRMED = frozenset({"PendingSubmit", "ApiPending"})
DONE = frozenset({"Cancelled", "ApiCancelled", "Inactive", "Filled"})


@dataclass(frozen=True)
class Check:
    name: str
    status: str  # ok | fail | info | skipped
    detail: str


class _Stop(Exception):
    pass


class _Run:
    def __init__(self) -> None:
        self.checks: list[Check] = []

    def add(self, name: str, status: str, detail: str) -> None:
        self.checks.append(Check(name, status, detail))

    def stop(self, name: str, detail: str) -> None:
        self.add(name, "fail", detail)
        raise _Stop


def _status(client: IBTradingClient, ref: str) -> str | None:
    return next((o.status for o in client.orders() if o.order_ref == ref), None)


def _still_open(client: IBTradingClient, refs: set[str], wait_s: float) -> set[str]:
    """Which of ``refs`` the broker still lists as open, polling a fresh response for up to ``wait_s``."""
    left = refs & {r for r, _ in client.open_refs()}
    for _ in range(max(1, int(wait_s / 0.5))):
        if not left:
            break
        client.wait(0.5)
        left = refs & {r for r, _ in client.open_refs()}
    return left


def _wait_for(client: IBTradingClient, ref: str, wanted: frozenset[str], wait_s: float) -> str | None:
    """Poll until the order has one of ``wanted`` statuses; returns the last status seen."""
    status = None
    for _ in range(max(1, int(wait_s / 0.5))):
        client.wait(0.5)
        status = _status(client, ref)
        if status in wanted:
            break
    return status


def run_paper_checks(
    make_client: Callable[[], IBTradingClient],
    *,
    host: str,
    port: int,
    live_port: int,
    client_id: int,
    second_client_id: int,
    expected_account: str | None,
    symbol: str = "SPY",
    place_orders: bool = False,
    fill: bool = False,
    run_id: str = "1",
    wait_s: float = 10.0,
    connect_timeout_s: float = 10.0,
) -> list[Check]:
    run = _Run()
    first: IBTradingClient | None = None
    second: IBTradingClient | None = None
    placed: list[str] = []
    try:
        if port == live_port or port in TWS_LIVE_PORTS:
            run.stop("paper port", f"port {port} is a live port; this check only ever talks to a paper login")
        run.add("paper port", "ok", f"{host}:{port} (live port {live_port} is refused)")

        first = make_client()
        try:
            first.connect(host, port, client_id, connect_timeout_s)
        except Exception as exc:
            run.stop(
                "connect",
                f"{type(exc).__name__}: {exc}. Is TWS / IB Gateway running with a paper login, with "
                f"'Enable ActiveX and Socket Clients' on and socket port {port}?",
            )
        run.add("connect", "ok", f"client id {client_id}")

        accounts = first.managed_accounts()
        if not accounts or any(not a.startswith("DU") for a in accounts):
            run.stop(
                "paper accounts only",
                f"this login manages {accounts or 'no accounts'}: not all are paper accounts (DU...). "
                "Nothing "
                "else was done.",
            )
        if expected_account is not None and expected_account not in accounts:
            run.stop("paper accounts only", f"account {expected_account} is not in this login ({accounts})")
        account = expected_account or accounts[0]
        run.add("paper accounts only", "ok", f"{accounts}; using {account}")

        cash = first.cash(account)
        run.add(
            "cash",
            "ok" if cash is not None else "fail",
            f"total cash in the base currency = {cash}" if cash is not None else "no total cash reported",
        )
        positions = first.positions(account)
        run.add(
            "positions",
            "info",
            f"{len(positions)} stock position(s): {[(p.symbol, p.quantity) for p in positions]}",
        )
        other = first.other_positions(account)
        run.add(
            "other instruments", "info", f"{other or 'none'} (live activation refuses an account with any)"
        )
        before = first.orders()
        run.add("orders known at connect", "info", f"{len(before)}: {sorted({o.status for o in before})}")
        fresh = first.open_refs()
        run.add(
            "open orders (fresh request)", "info", f"{len(fresh)} open; refs {[r for r, _ in fresh][:10]}"
        )
        execs = first.executions(account)
        missing = sum(1 for e in execs if e.commission is None)
        run.add("executions today", "info", f"{len(execs)}; {missing} without a commission report yet")
        stale = [r for r, _ in fresh if r.startswith(PREFIX)]
        if stale:
            # Seen on a real TWS: an order cancelled while still unacknowledged went live afterwards.
            for old in stale:
                with contextlib.suppress(Exception):
                    first.cancel(old)
            left = _still_open(first, set(stale), wait_s)
            run.add(
                "check orders left by an earlier run",
                "ok" if not left else "fail",
                f"found {stale}; " + ("cancelled" if not left else f"still working: {sorted(left)}"),
            )

        if not place_orders:
            run.add("orders", "skipped", "read-only run; add --orders to place one resting 1-share order")
            return run.checks

        # ---- one resting order that cannot fill: a buy limit at 1.00 -----------------------------------
        ref = f"{PREFIX}{run_id}-rest"
        resting = BrokerOrder(
            ref, symbol, Side.BUY, 1.0, OrderType.LIMIT, limit_price=1.0, time_in_force=TimeInForce.DAY
        )
        first.place(resting, account)
        placed.append(ref)
        status = _wait_for(first, ref, WORKING | DONE, wait_s)
        if status not in WORKING:
            reason = next((o.reason for o in first.orders() if o.order_ref == ref), "")
            run.stop(
                "place a resting order",
                f"the gateway did not take the order: status {status!r} after {wait_s:.0f}s. "
                + (f"It said: {reason}. " if reason else "It gave no reason. ")
                + "In TWS check API Settings: 'Read-Only API' must be off; and look for a confirmation "
                "dialog waiting in TWS.",
            )
        run.add(
            "place a resting order", "ok", f"BUY 1 {symbol} LMT 1.00 DAY -> status {status!r}, orderRef kept"
        )
        seen = ref in [r for r, _ in first.open_refs()]
        run.add(
            "fresh open orders show it", "ok" if seen else "fail", f"reqAllOpenOrders lists {ref}: {seen}"
        )

        # ---- the second client id: what the live supervisor and the kill switch rely on -----------------
        second = make_client()
        try:
            second.connect(host, port, second_client_id, connect_timeout_s)
        except Exception as exc:
            run.add("second client id connects", "fail", f"{type(exc).__name__}: {exc}")
            second = None
        if second is not None:
            run.add("second client id connects", "ok", f"client id {second_client_id}, at the same time")
            sees = ref in [r for r, _ in second.open_refs()]
            run.add(
                "second client sees the order",
                "ok" if sees else "fail",
                f"fresh open orders on client {second_client_id} list {ref}: {sees}",
            )
            cached = _status(second, ref)
            run.add(
                "second client's order status",
                "info",
                f"{cached!r} (the supervisor must not rely on this one)",
            )
            sent = second.cancel(ref)
            status = _wait_for(first, ref, DONE, wait_s) if sent else _status(first, ref)
            cancelled = status in ("Cancelled", "ApiCancelled")
            run.add(
                "cancel from the second client id",
                "info",
                f"cancel sent: {sent}; status seen by the placing client: {status!r}. "
                + (
                    "A different client id can cancel."
                    if cancelled
                    else "A different client id can NOT cancel. QuantLab's kill switch and cancel-all use "
                    "the "
                    "placing client id (live.client_id), so they do not depend on this."
                ),
            )
        if _status(first, ref) in WORKING:
            first.cancel(ref)
            status = _wait_for(first, ref, DONE, wait_s)
            run.add(
                "cancel from the placing client id",
                "ok" if status in ("Cancelled", "ApiCancelled") else "fail",
                f"status {status!r}",
            )
        gone = ref not in [r for r, _ in first.open_refs()]
        run.add("cancelled order leaves the open orders", "ok" if gone else "fail", f"{gone}")
        kept = next((o for o in first.orders() if o.order_ref == ref), None)
        run.add(
            "orderRef on the finished order",
            "ok" if kept is not None else "fail",
            f"still reported with its reference: {kept is not None}"
            + (f" (status {kept.status!r}, permId {kept.perm_id})" if kept else ""),
        )

        if not fill:
            run.add("fill", "skipped", "add --fill to buy 1 share at market and sell it again")
            return run.checks

        # ---- 1 share at market, then flat again ---------------------------------------------------------
        buy = f"{PREFIX}{run_id}-buy"
        first.place(BrokerOrder(buy, symbol, Side.BUY, 1.0, OrderType.MARKET), account)
        placed.append(buy)
        status = _wait_for(first, buy, frozenset({"Filled"}) | DONE, wait_s)
        if status != "Filled":
            run.add(
                "market order fills",
                "fail",
                f"status {status!r} after {wait_s:.0f}s (market closed?); cancelling",
            )
            return run.checks
        mine = [e for e in first.executions(account) if e.order_ref == buy]
        run.add(
            "market order fills",
            "ok" if mine else "fail",
            f"{len(mine)} execution(s) with orderRef {buy}: {[(e.side, e.shares, e.price) for e in mine]}",
        )
        for _ in range(max(1, int(wait_s))):
            if mine and all(e.commission is not None for e in mine):
                break
            first.wait(1.0)
            mine = [e for e in first.executions(account) if e.order_ref == buy]
        run.add(
            "commission report arrives",
            "ok" if mine and all(e.commission is not None for e in mine) else "fail",
            f"commissions {[e.commission for e in mine]}",
        )
        if second is not None:
            theirs = [e for e in second.executions(account) if e.order_ref == buy]
            run.add(
                "second client sees the execution",
                "ok" if theirs else "fail",
                f"{len(theirs)} execution(s) with the reference on client {second_client_id}",
            )
        held = next((p.quantity for p in first.positions(account) if p.symbol == symbol), 0.0)
        run.add("position after the buy", "info", f"{symbol}: {held}")
        sell = f"{PREFIX}{run_id}-sell"
        first.place(BrokerOrder(sell, symbol, Side.SELL, 1.0, OrderType.MARKET), account)
        placed.append(sell)
        status = _wait_for(first, sell, frozenset({"Filled"}) | DONE, wait_s)
        run.add("flat again", "ok" if status == "Filled" else "fail", f"SELL 1 {symbol} MKT -> {status!r}")
        return run.checks
    except _Stop:
        return run.checks
    finally:
        if first is not None and placed:
            for ref in placed:  # whatever happened: leave no check order working
                with contextlib.suppress(Exception):
                    if _status(first, ref) in WORKING | UNCONFIRMED:
                        first.cancel(ref)
                        first.wait(1.0)
            # Verified from a fresh broker response, not from the client's own idea of the status.
            try:
                left = _still_open(first, set(placed), wait_s)
            except Exception as exc:
                run.add("no check order left working", "fail", f"could not verify ({exc}); check TWS")
            else:
                run.add(
                    "no check order left working",
                    "ok" if not left else "fail",
                    "none open at the broker"
                    if not left
                    else f"STILL WORKING, cancel in TWS: {sorted(left)}",
                )
        for client in (second, first):
            if client is not None:
                with contextlib.suppress(Exception):
                    client.disconnect()
