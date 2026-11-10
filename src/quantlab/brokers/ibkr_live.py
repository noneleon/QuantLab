"""IBKR **live** broker adapter (LIVE-003). Real money. Never run against a real account by QuantLab's tests.

Only ``bootstrap`` builds it and only the OMS drives it (import-linter contracts). It connects to the
configured
live port only, and after every (re)connect the one configured live account must be managed by the login
and no
paper account may appear (a paper login on a live port would mean a mis-wired gateway).
"""

from __future__ import annotations

import time
from collections.abc import Callable
from dataclasses import replace
from datetime import UTC, datetime

from quantlab.brokers.base import BrokerError, BrokerSnapshot, BrokerUnavailable
from quantlab.brokers.ibkr import PAPER_ACCOUNT_PREFIX, IBKRPaperBroker, IBTradingClient
from quantlab.core.ids import is_valid

LEFT_ALONE = "left alone: not placed by QuantLab"


class IBKRLiveBroker(IBKRPaperBroker):
    name = "ibkr-live"
    mode = "live"
    price_state = "LIVE"

    def __init__(
        self,
        client: IBTradingClient,
        *,
        host: str,
        port: int,
        client_id: int,
        paper_port: int,
        account: str,
        connect_timeout_s: float = 10.0,
        ack_timeout_s: float = 5.0,
        commission_wait_s: float = 10.0,
        now: Callable[[], datetime] = lambda: datetime.now(UTC),
    ) -> None:
        if port == paper_port:
            raise BrokerError(
                f"port {port} is the paper port; the live adapter connects to the live port only"
            )
        if not account or account.startswith(PAPER_ACCOUNT_PREFIX):
            raise BrokerError(f"{account!r} is not a live IBKR account id")
        self._setup(
            client, host, port, client_id, account, connect_timeout_s, ack_timeout_s, commission_wait_s, now
        )

    def cancel_own(self, *, timeout_s: float = 5.0) -> dict[str, str]:
        """Cancel the orders QuantLab placed; orders placed by hand are left alone and listed.

        Works only on this adapter's own client id, which IBKR ties each order to. The result comes from a
        fresh open-orders response, because cached trades never disappear.
        """
        self._ensure()
        for ref, _ in self._client.open_refs():
            if is_valid(ref):
                self._client.cancel(ref)
        deadline = time.monotonic() + timeout_s
        while True:
            current = self._client.open_refs()
            own = [ref for ref, _ in current if is_valid(ref)]
            if not own or time.monotonic() >= deadline:
                break
            self._client.wait(0.2)
        left = dict.fromkeys(own, "still working at IBKR")
        left.update({f"ib-perm:{perm}": LEFT_ALONE for ref, perm in current if not is_valid(ref)})
        return left

    def snapshot(self) -> BrokerSnapshot:
        return replace(
            super().snapshot(), other_positions=tuple(self._client.other_positions(self._ensure()))
        )

    def _ensure(self) -> str:
        if self._account is not None and self._client.is_connected():
            return self._account
        try:
            if not self._client.is_connected():
                self._client.connect(self._host, self._port, self._client_id, self._connect_timeout)
            accounts = self._client.managed_accounts()
        except Exception as exc:
            self._account = None
            raise BrokerUnavailable(f"IBKR not reachable at {self._host}:{self._port}: {exc}") from exc
        paper = [a for a in accounts if a.startswith(PAPER_ACCOUNT_PREFIX)]
        if paper or self._expected not in accounts:
            self._client.disconnect()
            self._account = None
            raise BrokerError(
                f"refusing IBKR connection: expected live account {self._expected}, login has {accounts}"
            )
        self._account = self._expected
        return self._account
