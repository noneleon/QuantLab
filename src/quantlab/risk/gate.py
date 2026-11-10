"""Central pre-trade risk gate (RISK-001) and kill switch (RISK-004).

The OMS calls ``RiskGate.check`` for every order before anything reaches a broker; there is no other path (the
OMS is the only caller of ``BrokerAdapter.submit``). Every decision — approved or not — is stored with the
result of each check and the sha256 of the limits file (RISK-003).

Checks, in order (all are evaluated so the decision shows every reason): kill switch · limits file valid ·
broker mode is paper or activated live (DEC-0042) · symbol allowed · quantity · price reference (limit
price or a fresh quote) · quote state (LIVE required when configured) · quote age · spread · order notional ·
position notional after the order · gross exposure after the order · shorting · open orders · order rate ·
daily loss limit and drawdown limit (then only position-reducing orders) · buying power (cash account:
the order plus working buys must be covered by *settled* cash, RISK-006) · rejection cooldown · trading
session. Missing information is a rejection, never a pass.
"""

from __future__ import annotations

from collections.abc import Sequence
from dataclasses import dataclass, field
from datetime import datetime, timedelta
from pathlib import Path
from typing import Any

from sqlalchemy import select
from sqlalchemy.orm import Session

from quantlab.brokers.base import OrderType, Side
from quantlab.core.audit import AuditLog
from quantlab.core.clock import Clock, SystemClock
from quantlab.core.ids import new_id
from quantlab.data.calendars import SPECIAL_CALENDARS, session_bounds
from quantlab.data.market_data import NO_TRADE_FLAGS, DataState, Quote
from quantlab.portfolio.book import Book
from quantlab.risk.limits import RiskConfigError, RiskLimits, load_limits
from quantlab.risk.models import KillSwitchEvent, RiskDecision
from quantlab.risk.reference import load_reference
from quantlab.risk.settlement import unsettled_proceeds

DISENGAGE_CONFIRMATION = "DISENGAGE KILL SWITCH"
ENGAGE_CONFIRMATION = "ENGAGE KILL SWITCH"  # web console only: guards against an accidental click


class RiskError(RuntimeError):
    pass


@dataclass(frozen=True)
class OrderIntent:
    order_id: str
    symbol: str
    side: Side
    quantity: float
    order_type: OrderType
    limit_price: float | None = None
    stop_price: float | None = None
    # Derived by the OMS from stored orders, never taken from a caller:
    linked_entry_signed: float = 0.0  # bracket exit: the unfilled part of its entry (+ buy, - sell)
    oco_group: str | None = None  # at most one order of the group can fill
    protective_stop: float | None = None  # the stop price protecting this order's position (RISK-005)
    exit_leg: bool = False  # the exit of a bracket


@dataclass(frozen=True)
class PendingOrder:
    """A working order's unfilled remainder (counted at worst case by the exposure checks)."""

    symbol: str
    signed_quantity: float  # + buy, - sell
    price: float | None  # its limit/stop price, if any
    oco_group: str | None = None


@dataclass(frozen=True)
class RiskContext:
    broker_mode: str  # field order matters: keep new optional fields below
    book: Book
    marks: dict[str, float]  # latest prices per held symbol
    quote: Quote | None  # quote of the order's symbol
    open_orders: int
    recent_order_times: Sequence[datetime]
    start_of_day_equity: float | None
    pending: Sequence[PendingOrder] = ()
    unresolved_orders: int = 0  # PENDING_SUBMIT / SUBMIT_UNKNOWN: reconcile before trading on
    peak_equity: float | None = None  # high-water mark of recorded equity (drawdown limit)
    recent_rejections: int | None = None  # rejected orders in the last hour (cooldown); None = unknown
    broker_error: str | None = None  # the broker's open orders could not be read: no new orders
    recent_sales: Sequence[tuple[datetime, float]] | None = ()  # (executed_at, net proceeds); None = unknown
    live_refusal: str | None = (
        "no live activation"  # live brokers only: why orders may not go out (None = ok)
    )


@dataclass
class Decision:
    order_id: str
    approved: bool = True
    checks: list[dict[str, Any]] = field(default_factory=list)
    limits_sha256: str | None = None

    def check(self, name: str, ok: bool, detail: str) -> None:
        self.checks.append({"check": name, "ok": ok, "detail": detail})
        if not ok:
            self.approved = False

    @property
    def reasons(self) -> list[str]:
        return [f"{c['check']}: {c['detail']}" for c in self.checks if not c["ok"]]


class KillSwitch:
    """Append-only state; the latest event decides. Engage needs a reason; disengage also a typed phrase."""

    def __init__(self, clock: Clock | None = None, audit: AuditLog | None = None) -> None:
        self._clock = clock or SystemClock()
        self._audit = audit or AuditLog(self._clock)

    def state(self, session: Session) -> KillSwitchEvent | None:
        return session.execute(
            select(KillSwitchEvent).order_by(KillSwitchEvent.seq.desc()).limit(1)
        ).scalar_one_or_none()

    def engaged(self, session: Session) -> bool:
        last = self.state(session)
        return bool(last and last.engaged)

    def engage(
        self, session: Session, *, actor: str, reason: str, channel: str = "unspecified"
    ) -> KillSwitchEvent:
        return self._record(session, True, actor, reason, channel)

    def disengage(
        self, session: Session, *, actor: str, reason: str, confirmation: str, channel: str = "unspecified"
    ) -> KillSwitchEvent:
        if confirmation != DISENGAGE_CONFIRMATION:
            raise RiskError(f"to disengage the kill switch type exactly: {DISENGAGE_CONFIRMATION}")
        return self._record(session, False, actor, reason, channel)

    def _record(
        self, session: Session, engaged: bool, actor: str, reason: str, channel: str = "unspecified"
    ) -> KillSwitchEvent:
        if not reason.strip():
            raise RiskError("a reason is required")
        last = self.state(session)
        entry = KillSwitchEvent(
            id=new_id(),
            seq=(last.seq + 1) if last else 1,
            engaged=engaged,
            actor=actor,
            reason=reason.strip(),
            created_at=self._clock.now(),
        )
        session.add(entry)
        session.flush()
        self._audit.record(
            session,
            actor_type="user",
            actor=actor,
            action="risk.kill_switch." + ("engage" if engaged else "disengage"),
            details={"reason": reason.strip(), "channel": channel},
        )
        return entry


class RiskGate:
    def __init__(
        self, limits_file: Path, kill_switch: KillSwitch | None = None, clock: Clock | None = None
    ) -> None:
        self._limits_file = limits_file
        self._clock = clock or SystemClock()
        self._kill = kill_switch or KillSwitch(self._clock)

    def check(self, session: Session, intent: OrderIntent, ctx: RiskContext) -> Decision:
        d = Decision(intent.order_id)
        engaged = self._kill.engaged(session)
        d.check("kill switch", not engaged, "engaged: no new orders" if engaged else "not engaged")
        try:
            loaded = load_limits(self._limits_file)
        except RiskConfigError as exc:
            d.check("risk limits", False, str(exc))
            self._store(session, d)
            return d
        lim = loaded.limits
        d.limits_sha256 = loaded.sha256
        d.check("risk limits", True, f"{loaded.path.name} sha256 {loaded.sha256[:12]}")
        live = ctx.broker_mode == "live"
        d.check(
            "broker mode",
            ctx.broker_mode == "paper" or (live and ctx.live_refusal is None),
            f"{ctx.broker_mode}" + (f" ({ctx.live_refusal})" if live and ctx.live_refusal else ""),
        )
        if live:
            d.check(
                "live limits", lim.require_live_quotes, "require_live_quotes must be true for live orders"
            )
            d.check("live symbols", bool(lim.allowed_symbols), "live orders need an allowed_symbols list")
        if ctx.broker_error is not None:
            d.check("broker reachable", False, ctx.broker_error)
        d.check(
            "unresolved submissions",
            ctx.unresolved_orders == 0,
            f"{ctx.unresolved_orders} order(s) with unknown outcome (run reconcile first)",
        )
        if lim.allowed_symbols is not None:
            d.check("symbol allowed", intent.symbol in lim.allowed_symbols, intent.symbol)
        qty_ok = 0 < intent.quantity <= lim.max_order_quantity
        d.check("order quantity", qty_ok, f"{intent.quantity} (max {lim.max_order_quantity})")

        q = ctx.quote
        now = self._clock.now()
        touch: float | None = None
        if q is None:
            d.check("quote", False, f"no quote for {intent.symbol}")
        else:
            live_ok = q.state is DataState.LIVE or (not lim.require_live_quotes and not live)
            d.check("quote state", live_ok, f"{q.state.value}" + ("" if live_ok else " (LIVE required)"))
            stamp = q.exchange_ts or q.received_ts
            age = (now - stamp).total_seconds()
            d.check(
                "quote age",
                -2.0 <= age <= lim.max_quote_age_s,
                f"{age:.1f}s (max {lim.max_quote_age_s}s; future-dated quotes are refused)",
            )
            bad = sorted(set(q.flags) & NO_TRADE_FLAGS)
            d.check("quote flags", not bad, ", ".join(bad) if bad else "none")
            if q.bid and q.ask:
                spread = (q.ask - q.bid) / ((q.ask + q.bid) / 2) * 10_000
                spread_ok = 0 <= spread <= lim.max_spread_bps
                d.check("spread", spread_ok, f"{spread:.1f} bps (max {lim.max_spread_bps})")
            else:
                d.check("spread", False, "bid or ask missing: spread unknown")
            touch = (q.ask if intent.side is Side.BUY else q.bid) or q.last
        # Value the order at the most conservative price it could plausibly fill at (DEC-0027): the highest
        # of the touch, the limit and the stop: a far-away limit or stop cannot shrink the checked notional.
        reference = None
        if touch is not None and touch > 0:
            reference = max(
                p for p in (touch, intent.limit_price, intent.stop_price) if p is not None and p > 0
            )
        if reference is None:
            d.check("price reference", False, "no price to value the order")
            self._store(session, d)
            return d
        notional = intent.quantity * reference
        d.check(
            "order notional",
            notional <= lim.max_order_notional,
            f"{notional:.2f} (max {lim.max_order_notional})",
        )

        signed = intent.quantity if intent.side is Side.BUY else -intent.quantity
        held = ctx.book.quantity(intent.symbol)

        # Worst case: every same-direction working order on this symbol fills too, each valued at the
        # higher of its own limit/stop price and this order's reference price.
        # Orders of this order's own OCO group do not add up: at most one of them can fill.
        def partner(p: PendingOrder) -> bool:
            return intent.oco_group is not None and p.oco_group == intent.oco_group

        same = [
            p
            for p in ctx.pending
            if p.symbol == intent.symbol and (p.signed_quantity > 0) == (signed > 0) and not partner(p)
        ]
        same_side = sum(p.signed_quantity for p in same)
        after = held + same_side + signed + intent.linked_entry_signed
        plain_after = held + signed
        # "Reduces the position" only exempts an order when no other order on the symbol is working, on either
        # side: an opposite-side working order could flip the position first (with allow_short).
        working_here = any(p.symbol == intent.symbol and not partner(p) for p in ctx.pending)
        reduces = (
            not working_here
            and abs(plain_after) < abs(held)
            and (plain_after == 0 or (plain_after > 0) == (held > 0))
        )
        pos_value = abs(plain_after) * reference + sum(
            abs(p.signed_quantity) * max(p.price or 0.0, reference) for p in same
        )
        d.check(
            "position notional",
            pos_value <= lim.max_position_notional or reduces,
            f"{pos_value:.2f} after the order incl. working orders (max {lim.max_position_notional})",
        )
        d.check("short selling", after >= -1e-9 or lim.allow_short, f"position after the order {after}")
        # Direction only: unlike ``reduces`` this ignores other working orders, which do not change what a
        # protective stop protects.
        shrinks = abs(plain_after) < abs(held) and (plain_after == 0 or (plain_after > 0) == (held > 0))
        # Also not a new-risk order: it shrinks the position even if every same-side working order fills too.
        cannot_add = shrinks and abs(after) < abs(held) and (after == 0 or (after > 0) == (held > 0))
        self._stop_policy(d, lim, intent, touch, reduces or cannot_add, shrinks)

        # Equity (and so the daily loss check) is valued at *market* marks only — never at the order's
        # conservative reference price, which would inflate equity for a held position.
        assert q is not None
        market: float = q.mid or q.last or reference
        marks = {**ctx.marks, intent.symbol: market}
        snap = ctx.book.snapshot(marks)
        equity = snap["equity"]
        if equity is None or equity <= 0:
            d.check("equity", False, f"cannot value the account (unmarked {snap['unmarked_symbols']})")
        else:
            pending_other = 0.0
            for p in ctx.pending:
                if p.symbol == intent.symbol:
                    continue
                price = max(x for x in (p.price, ctx.marks.get(p.symbol), 0.0) if x is not None)
                if price <= 0:
                    d.check("working orders", False, f"cannot value working order on {p.symbol}")
                pending_other += abs(p.signed_quantity) * price
            held_value = abs(held) * market
            gross_after = (snap["gross_exposure"] or 0.0) - held_value + pos_value + pending_other
            frac = gross_after / equity
            d.check(
                "gross exposure",
                frac <= lim.max_gross_exposure_fraction or reduces,
                f"{frac:.3f} of equity after the order incl. working orders "
                f"(max {lim.max_gross_exposure_fraction})",
            )
            if ctx.start_of_day_equity:
                loss = 1 - equity / ctx.start_of_day_equity
                breached = loss >= lim.daily_loss_limit_fraction
                d.check(
                    "daily loss limit",
                    not breached or reduces,
                    f"{loss:.4f} below start of day (limit {lim.daily_loss_limit_fraction})"
                    + ("; only position-reducing orders allowed" if breached else ""),
                )
            else:
                d.check("daily loss limit", False, "start-of-day equity unknown")
            peak = max(x for x in (ctx.peak_equity, ctx.start_of_day_equity, equity) if x is not None)
            dd = 1 - equity / peak
            dd_breached = dd >= lim.max_drawdown_fraction
            d.check(
                "drawdown limit",
                not dd_breached or reduces,
                f"{dd:.4f} below the high-water mark {peak:.2f} (limit {lim.max_drawdown_fraction})"
                + ("; only position-reducing orders allowed" if dd_breached else ""),
            )
            self._reference_checks(d, lim, intent, ctx, equity, reference, pos_value, reduces, market)
        if not lim.allow_margin and intent.side is Side.BUY:
            # Cash account: this order and every working buy (at the higher of its price and its market
            # mark) must be covered by cash. Sells never need buying power.
            reserved = 0.0
            for p in ctx.pending:
                if p.signed_quantity <= 0:
                    continue
                mark = reference if p.symbol == intent.symbol else ctx.marks.get(p.symbol)
                price = max(x for x in (p.price, mark, 0.0) if x is not None)
                if price <= 0:
                    d.check("buying power", False, f"cannot value working buy on {p.symbol}")
                reserved += p.signed_quantity * price
            need = notional + reserved
            # RISK-006: only settled cash buys (no good-faith violations / free-riding in a cash account)
            unsettled = 0.0
            if lim.settlement_days > 0:
                if ctx.recent_sales is None:
                    d.check("settled cash", False, "recent sales unknown: cannot tell settled cash")
                else:
                    unsettled = unsettled_proceeds(
                        ctx.recent_sales, now, lim.settlement_days, lim.trading_calendar
                    )
            settled = ctx.book.cash - unsettled
            d.check(
                "buying power",
                need <= settled + 1e-9,
                f"{need:.2f} needed incl. {reserved:.2f} reserved by working buys; "
                f"settled cash {settled:.2f} (cash {ctx.book.cash:.2f}, unsettled sales {unsettled:.2f}, "
                f"T+{lim.settlement_days})",
            )
        if ctx.recent_rejections is None:
            d.check("rejection cooldown", False, "recent rejections unknown")
        else:
            cooling = ctx.recent_rejections >= lim.max_rejections_per_hour
            d.check(  # reducing a position never adds risk: the owner can always get out during a cooldown
                "rejection cooldown",
                not cooling or reduces,
                f"{ctx.recent_rejections} rejected in the last hour (max {lim.max_rejections_per_hour})"
                + ("; only position-reducing orders allowed" if cooling else ""),
            )
        d.check(
            "open orders",
            ctx.open_orders < lim.max_open_orders,
            f"{ctx.open_orders} open (max {lim.max_open_orders})",
        )
        minute_ago = now - timedelta(minutes=1)
        rate = sum(1 for t in ctx.recent_order_times if t >= minute_ago)
        d.check(
            "order rate",
            rate < lim.max_orders_per_minute,
            f"{rate} in the last minute (max {lim.max_orders_per_minute})",
        )
        cal = lim.trading_calendar
        if cal == "weekdays":
            d.check("trading session", now.weekday() < 5, f"weekdays calendar: {now:%A}")
        elif cal not in ("none", "24/7") and cal not in SPECIAL_CALENDARS:
            today = now.date()
            open_now = any(o <= now < c for _, o, c in session_bounds(cal, today, today))
            d.check(
                "trading session",
                open_now,
                f"{cal} {'open' if open_now else 'closed'} at {now:%Y-%m-%d %H:%M}Z",
            )
        self._store(session, d)
        return d

    @staticmethod
    def _stop_policy(
        d: Decision, lim: RiskLimits, intent: OrderIntent, touch: float | None, reduces: bool, shrinks: bool
    ) -> None:
        """RISK-005: when configured, new risk needs a protective stop, and not one too far away."""
        stop = intent.protective_stop
        if lim.require_protective_stop and stop is None and not intent.exit_leg:
            d.check("protective stop", reduces, "orders that add risk need a stop (use a bracket)")
        if lim.max_stop_loss_fraction is None or stop is None or touch is None or touch <= 0:
            return
        closing = intent.exit_leg or shrinks  # bracket exits and OCO stops on a holding
        entry = intent.limit_price if intent.limit_price and not closing else touch
        # An entry buys the risk; a closing order's side is the opposite of the position it protects.
        long_position = (intent.side is Side.BUY) != closing
        loss = (entry - stop) / entry if long_position else (stop - entry) / entry
        d.check(
            "stop distance",
            0 < loss <= lim.max_stop_loss_fraction,
            f"{loss:.4f} of the price (must be above 0 and at most {lim.max_stop_loss_fraction})",
        )

    def _reference_checks(
        self,
        d: Decision,
        lim: RiskLimits,
        intent: OrderIntent,
        ctx: RiskContext,
        equity: float,
        reference: float,
        pos_value: float,
        reduces: bool,
        market: float,
    ) -> None:
        """Sector, liquidity and volatility limits, when set. Missing data rejects; reducing is always
        allowed."""
        names = [
            ("sector exposure", lim.max_sector_exposure_fraction),
            ("liquidity", lim.max_order_adv_fraction),
            ("volatility", lim.max_symbol_annual_volatility),
        ]
        active = [name for name, value in names if value is not None]
        if not active:
            return
        try:
            data = load_reference(self._limits_file)
        except RiskConfigError as exc:
            for name in active:
                d.check(name, reduces, str(exc))
            return
        source = f"reference sha256 {data.sha256[:12]}"
        info = data.symbols.get(intent.symbol)
        if lim.max_order_adv_fraction is not None:
            adv = info.average_daily_volume if info else None
            if adv is None:
                d.check(
                    "liquidity",
                    reduces,
                    f"reference data has no average volume for {intent.symbol} ({source})",
                )
            else:
                share = intent.quantity / adv
                d.check(
                    "liquidity",
                    share <= lim.max_order_adv_fraction or reduces,
                    f"{share:.6f} of average daily volume (max {lim.max_order_adv_fraction}; {source})",
                )
        if lim.max_symbol_annual_volatility is not None:
            vol = info.annual_volatility if info else None
            if vol is None:
                d.check(
                    "volatility", reduces, f"reference data has no volatility for {intent.symbol} ({source})"
                )
            else:
                d.check(
                    "volatility",
                    vol <= lim.max_symbol_annual_volatility or reduces,
                    f"{vol:.3f} annual (max {lim.max_symbol_annual_volatility}; {source})",
                )
        if lim.max_sector_exposure_fraction is None:
            return
        sector = info.sector if info else None
        if sector is None:
            d.check(
                "sector exposure", reduces, f"reference data has no sector for {intent.symbol} ({source})"
            )
            return
        total = pos_value
        involved = {s for s, p in ctx.book.positions.items() if p.quantity} | {p.symbol for p in ctx.pending}
        for symbol in involved - {intent.symbol}:
            other = data.symbols.get(symbol)
            if other is None or other.sector is None:
                d.check("sector exposure", reduces, f"reference data has no sector for {symbol} ({source})")
                return
            if other.sector != sector:
                continue
            mark = ctx.marks.get(symbol)
            working = [p for p in ctx.pending if p.symbol == symbol]
            if mark is None and any(p.price is None for p in working):
                d.check("sector exposure", reduces, f"cannot value {symbol} ({source})")
                return
            held_here = abs(ctx.book.quantity(symbol)) * (mark or 0.0)
            total += held_here + sum(
                abs(p.signed_quantity) * max(p.price or 0.0, mark or 0.0) for p in working
            )
        fraction = total / equity
        d.check(
            "sector exposure",
            fraction <= lim.max_sector_exposure_fraction or reduces,
            f"{sector}: {fraction:.3f} of equity after the order "
            f"(max {lim.max_sector_exposure_fraction}; {source})",
        )

    def _store(self, session: Session, d: Decision) -> None:
        session.add(
            RiskDecision(
                id=new_id(),
                order_id=d.order_id,
                approved=d.approved,
                checks=_json(d.checks),
                limits_sha256=d.limits_sha256,
                created_at=self._clock.now(),
            )
        )
        session.flush()


def _json(obj: Any) -> str:
    import json

    return json.dumps(obj, sort_keys=True, default=str)
