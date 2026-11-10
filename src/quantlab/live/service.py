"""Live trading gates, activation and crash recovery (LIVE-003, LIVE-004, DEC-0042).

Activation is the only thing that makes an order eligible, and it requires every gate to pass at that moment.
It expires by itself, and engaging the kill switch ends it. The state is an append-only table read on every
order, so ending it takes effect at once in every process. Whatever is active, the kill switch, the live
limits
file and the central risk gate still apply to each order. Cancelling never needs an activation.

Boundary: these checks stop mistakes and other programs' routes through QuantLab. Code running as the same
operating-system user can still write to the database directly; see KI-0095.
"""

from __future__ import annotations

import hashlib
import hmac
import json
import math
import secrets
from collections.abc import Callable
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any

from pydantic import SecretStr
from sqlalchemy import func, select
from sqlalchemy.orm import Session, sessionmaker

from quantlab.brokers.base import BrokerSnapshot
from quantlab.core.audit import AuditEntry, AuditLog
from quantlab.core.clock import Clock, SystemClock
from quantlab.core.config import Settings
from quantlab.core.ids import new_id
from quantlab.core.secret_store import SecretNotFoundError, SecretStore
from quantlab.oms.models import LiveEvent
from quantlab.oms.service import OMS, ReconciliationReport
from quantlab.risk.gate import KillSwitch
from quantlab.risk.limits import RiskConfigError, load_limits
from quantlab.risk.models import KillSwitchEvent

_SCRYPT = {"n": 2**15, "r": 8, "p": 1, "maxmem": 64 * 1024 * 1024}
MAX_REFUSALS_PER_HOUR = 5
_ACTIVATION_KINDS = ("activate", "deactivate")


class LiveError(RuntimeError):
    pass


@dataclass(frozen=True)
class Gate:
    name: str
    ok: bool
    detail: str


@dataclass(frozen=True)
class LiveStatus:
    configured: bool
    account: str | None
    active: bool
    expires_at: str | None
    reason: str


def confirmation_phrase(account: str) -> str:
    return f"ENABLE LIVE TRADING {account}"


def hash_passphrase(passphrase: str) -> str:
    """Only this salted hash is stored, so reading the secret store does not reveal the passphrase."""
    salt = secrets.token_bytes(16)
    return f"scrypt${salt.hex()}${hashlib.scrypt(passphrase.encode(), salt=salt, **_SCRYPT).hex()}"


def verify_passphrase(passphrase: str, stored: str) -> bool:
    try:
        scheme, salt, expected = stored.split("$")
        if scheme != "scrypt":
            return False
        actual = hashlib.scrypt(passphrase.encode(), salt=bytes.fromhex(salt), **_SCRYPT)
        return hmac.compare_digest(actual.hex(), expected)
    except ValueError:
        return False


def _aware(value: datetime | None) -> datetime | None:
    return value if value is None or value.tzinfo else value.replace(tzinfo=UTC)


def oms_account(account: str) -> str:
    return f"ibkr-live-{account}"


def _last_event(session: Session, account: str) -> LiveEvent | None:
    return session.execute(
        select(LiveEvent).where(LiveEvent.account == account).order_by(LiveEvent.seq.desc()).limit(1)
    ).scalar_one_or_none()


def latest(session: Session, account: str) -> LiveEvent | None:
    """The last activation or deactivation."""
    return session.execute(
        select(LiveEvent)
        .where(LiveEvent.account == account, LiveEvent.kind.in_(_ACTIVATION_KINDS))
        .order_by(LiveEvent.seq.desc())
        .limit(1)
    ).scalar_one_or_none()


def refusal(session: Session, account: str, now: datetime) -> str | None:
    """Why a live order may not be placed right now; None only during an unexpired activation."""
    last = latest(session, account)
    if last is None or last.kind != "activate":
        return "live trading is not activated"
    expires = _aware(last.expires_at)
    if expires is None or now >= expires:
        return "the live activation has expired"
    # By sequence, never the wall clock: a kill during activation or a clock step must still count.
    since = int(json.loads(last.details).get("kill_seq", -1))
    engaged_since = session.execute(
        select(func.count())
        .select_from(KillSwitchEvent)
        .where(KillSwitchEvent.engaged.is_(True), KillSwitchEvent.seq > since)
    ).scalar_one()
    if engaged_since:
        return "the kill switch was engaged since this activation: activate again"
    created = _aware(last.created_at)
    if created is None or now < created:  # a clock set back must not lengthen an activation
        return "the clock moved back since this activation: activate again"
    return None


def activated_accounts(session: Session) -> set[str]:
    return set(session.execute(select(LiveEvent.account).where(LiveEvent.kind == "activate")).scalars())


def first_starting_cash(session: Session, account: str) -> float | None:
    row = session.execute(
        select(LiveEvent)
        .where(LiveEvent.account == account, LiveEvent.kind == "activate")
        .order_by(LiveEvent.seq)
        .limit(1)
    ).scalar_one_or_none()
    return None if row is None else float(json.loads(row.details)["starting_cash"])


def cash_adjustment(session: Session, account: str) -> float:
    """Deposits, withdrawals, dividends and similar, as recorded by the owner."""
    rows = session.execute(
        select(LiveEvent).where(LiveEvent.account == account, LiveEvent.kind == "cash_adjust")
    ).scalars()
    return sum(float(json.loads(r.details)["amount"]) for r in rows)


def _unacknowledged_anomalies(session: Session, account: str) -> list[str]:
    """Anomalies are audited, so they survive restarts until the owner acknowledges them."""
    ack = session.execute(
        select(LiveEvent)
        .where(LiveEvent.account == account, LiveEvent.kind == "anomaly_ack")
        .order_by(LiveEvent.seq.desc())
        .limit(1)
    ).scalar_one_or_none()
    query = select(AuditEntry).where(
        AuditEntry.action == "oms.anomaly", AuditEntry.target == oms_account(account)
    )
    if ack is not None:  # by audit sequence, never the wall clock
        query = query.where(AuditEntry.seq > int(json.loads(ack.details)["audit_seq"]))
    return [str(e.details)[:200] for e in session.execute(query).scalars()]


def differences(
    report: ReconciliationReport, stored_anomalies: list[str], cash_tolerance: float
) -> list[Any]:
    """Everything that must stop live trading: positions, orders, anomalies and cash."""
    found: list[Any] = [*report.position_mismatches, *report.open_order_mismatches, *report.anomalies]
    found += [a for a in stored_anomalies if a not in found]
    if report.cash_difference is not None and abs(report.cash_difference) > cash_tolerance:
        found.append({"cash_difference": report.cash_difference})
    return found


class LiveService:
    def __init__(
        self,
        settings: Settings,
        sessions: sessionmaker[Session],
        store: SecretStore,
        kill: KillSwitch,
        make_oms: Callable[[float], OMS],
        snapshot: Callable[[], BrokerSnapshot],
        clock: Clock | None = None,
    ) -> None:
        self._settings = settings
        self._sessions = sessions
        self._secrets = store
        self._kill = kill
        self._make_oms = make_oms
        self._snapshot = snapshot
        self._clock = clock or SystemClock()
        self._audit = AuditLog(self._clock)
        self._last_cancel: datetime | None = None

    @property
    def account(self) -> str | None:
        return self._settings.live.ibkr_account

    def _require_account(self) -> str:
        if self.account is None:
            raise LiveError("live.ibkr_account is not configured")
        return self.account

    def status(self) -> LiveStatus:
        live = self._settings.live
        if not live.enabled or live.ibkr_account is None:
            return LiveStatus(
                False, live.ibkr_account, False, None, "live trading is off in the configuration"
            )
        with self._sessions() as session:
            reason = refusal(session, live.ibkr_account, self._clock.now())
            last = latest(session, live.ibkr_account)
            expires = _aware(last.expires_at) if last is not None and reason is None else None
        return LiveStatus(
            True,
            live.ibkr_account,
            reason is None,
            expires.isoformat() if expires else None,
            reason or "active",
        )

    def set_passphrase(self, passphrase: str, *, actor: str) -> None:
        if len(passphrase) < 12:
            raise LiveError("use a passphrase of at least 12 characters")
        with self._sessions() as session:
            self._secrets.set(
                self._settings.live.activation_secret,
                SecretStr(hash_passphrase(passphrase)),
                session=session,
                actor=actor,
            )
            session.commit()

    def _static_gates(self, passphrase: str | None) -> list[Gate]:
        s = self._settings
        live = s.live
        md = s.market_data
        gates = [
            Gate(
                "configuration",
                live.enabled and live.ibkr_account is not None,
                "[live] enabled and ibkr_account set",
            ),
            Gate("no remote access", not s.server.remote_access, "the API must stay on this computer"),
            Gate("cash tolerance", True, f"{live.cash_tolerance:g}"),
            Gate(
                "live market data",
                md.realtime == "ibkr" and md.require_live and md.ibkr_data_type == "live",
                "market_data: realtime = ibkr, require_live = true, ibkr_data_type = live",
            ),
        ]
        limits_file = s.live_limits_file
        try:
            limits = load_limits(limits_file).limits
        except RiskConfigError as exc:
            gates.append(Gate("live risk limits", False, str(exc)))
        else:
            problems = []
            if limits_file.resolve() == Path(s.risk_limits_file).resolve():
                problems.append("must be a separate file from the paper limits")
            if not limits.require_live_quotes:
                problems.append("require_live_quotes must be true")
            if not limits.allowed_symbols:
                problems.append("allowed_symbols must list what may be traded")
            if limits.trading_calendar in ("none", "24/7", "weekdays"):
                problems.append("trading_calendar must be a real exchange calendar")
            gates.append(Gate("live risk limits", not problems, "; ".join(problems) or str(limits_file)))
        try:
            expected = self._secrets.get(live.activation_secret).get_secret_value()
        except SecretNotFoundError:
            gates.append(Gate("activation secret", False, "not set: run `quantlab live set-passphrase`"))
        else:
            if passphrase is None:
                gates.append(Gate("activation secret", True, "set (not checked yet)"))
            else:
                match = verify_passphrase(passphrase, expected)
                gates.append(Gate("activation secret", match, "matches" if match else "does not match"))
        with self._sessions() as session:
            engaged = self._kill.engaged(session)
        gates.append(Gate("kill switch", not engaged, "engaged" if engaged else "not engaged"))
        return gates

    def _evaluate(self, passphrase: str | None) -> tuple[list[Gate], float | None]:
        """Every gate and the broker's cash from one read. Writes nothing and places nothing."""
        gates = self._static_gates(passphrase)
        if not all(g.ok for g in gates):
            return [*gates, Gate("broker", False, "not contacted until the gates above pass")], None
        account = self._require_account()
        tolerance = self._settings.live.cash_tolerance
        try:
            snapshot = self._snapshot()
            with self._sessions() as session:
                starting = first_starting_cash(session, account)
            found: list[Any] = list(
                snapshot.other_positions
            )  # never traded here, so never visible to the limits
            if starting is None:  # first activation: nothing to compare with, and nothing may be pinned yet
                found += [*snapshot.positions, *sorted(snapshot.open_order_ids)]
            else:
                report = self._make_oms(starting).reconcile()
                with self._sessions() as session:
                    stored = _unacknowledged_anomalies(session, account)
                found += differences(report, stored, tolerance)
        except Exception as exc:  # any failure to verify the broker refuses activation
            return [*gates, Gate("broker", False, f"could not verify the broker: {exc}")], None
        gates.append(Gate("broker", True, f"account {account} verified, cash {snapshot.cash:,.2f}"))
        detail = json.dumps(found, default=str)[:400] if found else "clean"
        gates.append(Gate("reconciliation", not found, detail))
        return gates, snapshot.cash

    def check(self, passphrase: str | None = None) -> list[Gate]:
        return self._evaluate(passphrase)[0]

    def _refusals_last_hour(self, session: Session, account: str, now: datetime) -> int:
        return int(
            session.execute(
                select(func.count())
                .select_from(AuditEntry)
                .where(
                    AuditEntry.action == "live.activate_refused",
                    AuditEntry.target == account,
                    AuditEntry.ts >= now - timedelta(hours=1),
                )
            ).scalar_one()
        )

    def _refuse(self, account: str, actor: str, why: list[str]) -> None:
        with self._sessions() as session:
            self._audit.record(
                session, actor_type="user", actor=actor, action="live.activate_refused", target=account,
                details={"why": why},
            )  # fmt: skip
            session.commit()

    def activate(self, *, passphrase: str, confirmation: str, hours: float, actor: str) -> LiveStatus:
        account = self._require_account()
        now = self._clock.now()
        with self._sessions() as session:
            if self._refusals_last_hour(session, account, now) >= MAX_REFUSALS_PER_HOUR:
                raise LiveError("too many refused activations in the last hour; try again later")
            before = _last_event(session, account)
            kill_before = self._kill.state(session)
        before_seq = before.seq if before else 0
        kill_seq = kill_before.seq if kill_before else 0
        if confirmation != confirmation_phrase(account):
            self._refuse(account, actor, ["wrong confirmation phrase"])
            raise LiveError(f"to activate, type exactly: {confirmation_phrase(account)}")
        limit = self._settings.live.max_activation_hours
        if not 0 < hours <= limit:
            raise LiveError(f"hours must be above 0 and at most {limit:g}")
        gates, cash = self._evaluate(passphrase)
        failed = [g for g in gates if not g.ok]
        if failed or cash is None:
            self._refuse(account, actor, [g.name for g in failed])
            raise LiveError("; ".join(f"{g.name}: {g.detail}" for g in failed))
        with self._sessions() as session:
            last = _last_event(session, account)
            if (last.seq if last else 0) != before_seq:
                raise LiveError("live trading state changed during activation; nothing was activated")
            kill_now = self._kill.state(session)
            if (kill_now.seq if kill_now else 0) != kill_seq:
                raise LiveError("the kill switch changed during activation; nothing was activated")
            starting = first_starting_cash(session, account)
            session.add(
                LiveEvent(
                    id=new_id(), account=account, seq=before_seq + 1, kind="activate", actor=actor,
                    created_at=self._clock.now(), expires_at=now + timedelta(hours=hours),
                    details=json.dumps(
                        {"starting_cash": starting if starting is not None else cash, "kill_seq": kill_seq}
                    ),
                )
            )  # fmt: skip
            self._audit.record(
                session, actor_type="user", actor=actor, action="live.activate", target=account,
                details={"hours": hours, "gates": [g.__dict__ for g in gates]},
            )  # fmt: skip
            session.commit()
        return self.status()

    def _append(self, kind: str, actor: str, details: dict[str, Any]) -> None:
        account = self._require_account()
        with self._sessions() as session:
            last = _last_event(session, account)
            session.add(
                LiveEvent(
                    id=new_id(), account=account, seq=(last.seq + 1) if last else 1, kind=kind, actor=actor,
                    created_at=self._clock.now(), expires_at=None, details=json.dumps(details),
                )
            )  # fmt: skip
            self._audit.record(
                session,
                actor_type="user",
                actor=actor,
                action=f"live.{kind}",
                target=account,
                details=details,
            )
            session.commit()

    def deactivate(self, *, actor: str, reason: str) -> LiveStatus:
        self._append("deactivate", actor, {"reason": reason})
        return self.status()

    def adjust_cash(self, amount: float, *, actor: str, reason: str) -> None:
        """Record a deposit, withdrawal, dividend or fee so the book matches the broker. Keeps its reason."""
        if amount == 0 or not math.isfinite(amount) or not reason.strip():
            raise LiveError("an adjustment needs a non-zero amount and a reason")
        self._append("cash_adjust", actor, {"amount": amount, "reason": reason})

    def acknowledge_anomalies(self, *, actor: str, reason: str) -> None:
        if not reason.strip():
            raise LiveError("a reason is required")
        with self._sessions() as session:
            newest = session.execute(select(func.max(AuditEntry.seq))).scalar_one()
        self._append("anomaly_ack", actor, {"reason": reason, "audit_seq": int(newest or 0)})

    def oms(self) -> OMS:
        account = self._require_account()
        with self._sessions() as session:
            starting = first_starting_cash(session, account)
        if starting is None:
            raise LiveError("this live account has never been activated")
        return self._make_oms(starting)

    def recover(self, *, actor: str) -> tuple[ReconciliationReport, list[Any]]:
        """LIVE-004: broker facts first. Differences engage the kill switch; nothing is ever resubmitted."""
        account = self._require_account()
        report = self.oms().reconcile()
        with self._sessions() as session:
            stored = _unacknowledged_anomalies(session, account)
        found = differences(report, stored, self._settings.live.cash_tolerance)
        if found:
            with self._sessions() as session:
                if not self._kill.engaged(session):
                    self._kill.engage(
                        session,
                        actor=actor,
                        reason="recovery found differences with the broker",
                        channel="recovery",
                    )
                    session.commit()
        return report, found

    def cancel_if_inactive(self, oms: OMS, cancel: Callable[[str], Any]) -> Any:
        """Working orders must not outlive the activation that allowed them (run by the live supervisor).

        Returns what ``cancel`` reported, or None if nothing was attempted.
        """
        account = self._require_account()
        with self._sessions() as session:
            why = refusal(session, account, self._clock.now())
            working = any(
                st.value in ("SUBMITTED", "ACCEPTED", "PARTIALLY_FILLED")
                for _, st in oms.orders(session, limit=None)
            )
        now = self._clock.now()
        if (
            why is None
            or not working
            or (self._last_cancel and now - self._last_cancel < timedelta(minutes=1))
        ):
            return None
        self._last_cancel = now  # at most once a minute while the gateway is down
        return cancel(f"live activation ended: {why}")
