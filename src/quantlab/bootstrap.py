"""Application wiring shared by the CLI and the API (one composition root, no duplicated setup).

``AppContext`` loads settings, opens the metadata DB (migrating it), and builds services on demand.
The engine adapter is created lazily because it requires a pinned LEAN image, which commands such
as ``strategy add`` do not need.
"""

from __future__ import annotations

import contextlib
import secrets
import threading
import time
from dataclasses import dataclass, field
from datetime import UTC, datetime
from pathlib import Path
from typing import Any, cast

from pydantic import SecretStr
from sqlalchemy import Engine
from sqlalchemy.orm import Session, sessionmaker

from quantlab.ai.assistant import build_gateway
from quantlab.ai.context import ProjectContext
from quantlab.ai.gateway import ToolGateway
from quantlab.ai.proposals import ProposalStore
from quantlab.ai.providers import AnthropicProvider, OllamaProvider, OpenAIProvider, Provider
from quantlab.backtest.service import BacktestService
from quantlab.brokers.base import BrokerSnapshot, BrokerUnavailable
from quantlab.brokers.ibkr import IBKRPaperBroker
from quantlab.brokers.ibkr_live import IBKRLiveBroker
from quantlab.brokers.paper import PaperBroker
from quantlab.core.audit import AuditLog
from quantlab.core.config import Settings, load_settings
from quantlab.core.db import create_db_engine, current_revision, head_revision, migrate, session_factory
from quantlab.core.logging import configure_from_settings, get_logger
from quantlab.core.plugins import PluginLoad, load_plugins
from quantlab.core.secret_store import SecretError, SecretNotFoundError, SecretStore
from quantlab.data.catalog import DataCatalog
from quantlab.data.market_data import MarketDataError, Quote
from quantlab.engine import EngineAdapter, create_engine_adapter
from quantlab.lifecycle.service import LifecycleService
from quantlab.live.service import LiveService, LiveStatus, activated_accounts
from quantlab.live.service import cash_adjustment as live_cash_adjustment
from quantlab.live.service import oms_account as live_oms_account
from quantlab.live.service import refusal as live_refusal
from quantlab.ml.service import MLService
from quantlab.oms import queries as oms_queries
from quantlab.oms.alerts import Alerter
from quantlab.oms.health import HealthReport
from quantlab.oms.service import OMS
from quantlab.oms.states import WORKING, OrderState
from quantlab.oms.supervisor import Supervisor
from quantlab.optimize.service import OptimizationService
from quantlab.risk.gate import KillSwitch, RiskGate
from quantlab.strategies.registry import StrategyRegistry
from quantlab.strategies.workspace import StrategyWorkspace

API_TOKEN_REF = "secret://quantlab/api/token"  # noqa: S105 - reference name, not a secret
KILL_CONNECT_RETRY_S = 15.0  # another QuantLab command may hold the live client id for a moment
DEFAULT_CONFIG = """# QuantLab configuration. Reference: docs/CONFIGURATION_REFERENCE.md
# Unknown keys are rejected. Secrets never go in this file (use the OS keyring / secret:// references).

[server]
host = "127.0.0.1"
port = 8765

[engine.lean]
launcher = "docker"
# Pin the LEAN image by digest (required before running backtests):
# image = "quantconnect/lean@sha256:<digest>"

[logging]
level = "INFO"
"""

log = get_logger(__name__)


class BootstrapError(RuntimeError):
    pass


class AiNotConfigured(BootstrapError):
    pass


def _no_oms(_starting: float) -> OMS:
    raise BootstrapError("the read-only live status has no broker")


def _no_snapshot() -> BrokerSnapshot:
    raise BootstrapError("the read-only live status has no broker")


@dataclass
class InitReport:
    home: Path
    created_config: bool
    db_revision: str | None
    token_created: bool
    token_storage: str  # "keyring" | "existing" | "unavailable"
    new_token: SecretStr | None = None  # only set when the keyring was unavailable and the user must store it


@dataclass
class AppContext:
    settings: Settings
    db: Engine
    sessions: sessionmaker[Session]
    secrets: SecretStore = field(default_factory=SecretStore)
    _engine: EngineAdapter | None = None

    @classmethod
    def open(
        cls,
        home: Path | str | None = None,
        *,
        configure_logging: bool = True,
        overrides: dict[str, Any] | None = None,
        secret_store: SecretStore | None = None,
    ) -> AppContext:
        settings = load_settings(home, overrides)
        if not settings.home.is_dir():
            raise BootstrapError(f"QuantLab home {settings.home} does not exist; run `quantlab init` first")
        settings.layout.ensure()
        if configure_logging:
            configure_from_settings(settings)
        db = create_db_engine(settings.database_url)
        if current_revision(db) != head_revision(db):
            migrate(db)
        return cls(settings, db, session_factory(db), secret_store or SecretStore())

    def close(self) -> None:
        self.db.dispose()

    # ---- services ------------------------------------------------------------------------------
    @property
    def registry(self) -> StrategyRegistry:
        return StrategyRegistry()

    @property
    def workspace(self) -> StrategyWorkspace:
        return StrategyWorkspace(self.registry)

    @property
    def data(self) -> DataCatalog:
        return DataCatalog(self.settings.data_root)

    @property
    def engine(self) -> EngineAdapter:
        if self._engine is None:
            self._engine = create_engine_adapter(self.settings)
        return self._engine

    def optimizer(self, cancel: threading.Event | None = None) -> OptimizationService:
        return OptimizationService(self.sessions, self.backtests(cancel), self.registry, cancel=cancel)

    def read_only_optimizer(self) -> OptimizationService:
        return OptimizationService(self.sessions, self.read_only_backtests(), self.registry)

    def lifecycle(self) -> LifecycleService:
        backtests = self.read_only_backtests()
        return LifecycleService(
            self.settings,
            self.sessions,
            backtests,
            OptimizationService(self.sessions, backtests, self.registry),
        )

    def kill_switch(self) -> KillSwitch:
        return KillSwitch()

    def _quote_source(
        self, session: Session | None, *, live: bool = False, client_id: int | None = None
    ) -> Any:
        """Real-time quotes for an OMS; ``live`` reads from the live gateway port."""
        from quantlab.data.factory import ibkr_provider, realtime_provider

        provider: list[Any] = []  # built on first use: cancelling orders must never depend on market data
        retry_at: list[float] = [
            0.0
        ]  # after a failed build/connect: no new attempt for 30 s (no timeout storm)

        lock = (
            threading.Lock()
        )  # the gateway's quote thread and the risk gate share one (non-thread-safe) client

        def quote(symbol: str) -> Quote | None:
            with lock:
                return _quote(symbol)

        symbol_retry_at: dict[str, float] = {}  # after a MarketDataError for one symbol: 30 s for that symbol

        def _quote(symbol: str) -> Quote | None:
            if time.monotonic() < max(retry_at[0], symbol_retry_at.get(symbol, 0.0)):
                return None
            try:
                if not provider:
                    provider.append(
                        ibkr_provider(self.settings, live=True, client_id=client_id)
                        if live
                        else realtime_provider(self.settings, self.data, cast(Session, session))
                    )
                source = provider[0]
                # Providers that keep subscriptions open (IBKR) are asked for the latest quote, not a
                # per-call snapshot (subscribe / wait / unsubscribe), which hits IB pacing limits (KI-0080).
                latest = getattr(source, "latest", None)
                quotes = latest([symbol]) if latest is not None else source.snapshot([symbol])
            except MarketDataError as exc:  # no quote: no paper fill, and the risk gate rejects new orders
                symbol_retry_at[symbol] = time.monotonic() + 30.0  # no repeated waits under the lock
                log.warning("paper.quote_unavailable", symbol=symbol, error=str(exc))
                return None
            except Exception as exc:  # e.g. IB Gateway down, catalog unreadable: fail closed the same way
                retry_at[0] = time.monotonic() + 30.0
                if provider:  # free the IB client id before the rebuild connects again
                    with contextlib.suppress(Exception):
                        provider[0].close()
                provider.clear()  # rebuilt (reconnected) on the next attempt, outside this back-off
                log.warning("paper.quote_source_failed", symbol=symbol, error=repr(exc))
                return None
            return quotes[0] if quotes else None

        return quote

    def paper_oms(self, session: Session) -> OMS:
        """Paper account OMS: paper broker + central risk gate + configured real-time quotes (DEC-0007)."""
        paper = self.settings.paper
        quote = self._quote_source(session)
        gate = RiskGate(self.settings.risk_limits_file, self.kill_switch())
        if paper.broker == "ibkr":
            return OMS(
                self.sessions,
                self.ibkr_paper_broker(),
                gate,
                quote,
                account=paper.oms_account,
                starting_cash=paper.oms_starting_cash,
            )
        broker = PaperBroker(
            self.settings.home / "paper" / f"{paper.account}.json",
            quote,
            starting_cash=paper.starting_cash,
            commission_per_share=paper.commission_per_share,
            min_commission=paper.min_commission,
            slippage_bps=paper.slippage_bps,
            allow_short=paper.allow_short,
        )
        return OMS(
            self.sessions, broker, gate, quote, account=paper.account, starting_cash=paper.starting_cash
        )

    # ---- live trading (LIVE-003): built only for the `quantlab live` commands and the kill switch
    def _live_broker(self, client_id: int, *, minimal_sync: bool = False) -> IBKRLiveBroker:
        from quantlab.brokers.ib_async_trading import IbAsyncTradingClient

        live, ib = self.settings.live, self.settings.brokers.ibkr
        if live.ibkr_account is None:
            raise BootstrapError("live.ibkr_account is not configured")
        return IBKRLiveBroker(
            IbAsyncTradingClient(strict_sync=not minimal_sync, minimal_sync=minimal_sync), host=ib.host,
            port=ib.port_live, client_id=client_id,
            paper_port=ib.port_paper, account=live.ibkr_account,
        )  # fmt: skip

    def live(self, client_id: int | None = None) -> LiveService:
        live = self.settings.live
        account = live.ibkr_account
        broker: list[IBKRLiveBroker] = []
        quotes_id = live.supervisor_market_data_client_id if client_id == live.supervisor_client_id else None

        def get_broker() -> IBKRLiveBroker:
            if not broker:
                broker.append(self._live_broker(client_id if client_id is not None else live.client_id))
            return broker[0]

        def gate(session: Session) -> str | None:
            if not live.enabled or account is None:
                return "live trading is off in the configuration"
            return live_refusal(session, account, datetime.now(UTC))

        def make_oms(starting_cash: float) -> OMS:
            assert account is not None
            return OMS(
                self.sessions,
                get_broker(),
                RiskGate(self.settings.live_limits_file, self.kill_switch()),
                self._quote_source(None, live=True, client_id=quotes_id),
                account=live_oms_account(account),
                starting_cash=starting_cash,
                live_gate=gate,
                cash_adjustment=lambda s: live_cash_adjustment(s, account),
            )

        return LiveService(
            self.settings,
            self.sessions,
            self.secrets,
            self.kill_switch(),
            make_oms,
            lambda: get_broker().snapshot(),
        )

    def cancel_live_orders(self, reason: str) -> dict[str, str] | None:
        """Kill switch: cancel QuantLab's own open live orders over a connection that is always closed.

        Returns what may still be working, or None if no live account has ever been activated. It does not
        depend on ``live.enabled``: a working order must be cancelled even after live is switched off.
        """
        account = self.settings.live.ibkr_account
        with self.sessions() as session:
            activated = activated_accounts(session)
            if not activated:
                return None
            if account is None or account not in activated:  # never read as "nothing to cancel"
                return {"live account": "an activated account is not the configured live.ibkr_account"}
            known = {o.id for o, _ in oms_queries.orders_with_state(session, live_oms_account(account), None)}
        left = self._cancel_at_broker(known)
        with self.sessions() as session:  # orders whose outcome the broker cannot tell us yet
            for order, state in oms_queries.orders_with_state(session, live_oms_account(account), None):
                if state in (OrderState.PENDING_SUBMIT, OrderState.SUBMIT_UNKNOWN):
                    left.setdefault(order.id, state.value)
        with self.sessions() as session:
            AuditLog().record(
                session, actor_type="system", actor="kill switch", action="live.emergency_cancel",
                target=account,
                details={"reason": reason, "still_working": left},
            )  # fmt: skip
            session.commit()
        return left

    def _cancel_at_broker(self, known: set[str]) -> dict[str, str]:
        """The client id that placed the orders; it may be in use for a moment, so connecting is retried."""
        deadline = time.monotonic() + KILL_CONNECT_RETRY_S
        while True:
            broker = self._live_broker(self.settings.live.client_id, minimal_sync=True)
            try:
                return broker.cancel_own(known)
            except BrokerUnavailable:
                if time.monotonic() >= deadline:
                    raise
            finally:
                broker.close()
            time.sleep(1.0)

    def _live_supervisor_file(self) -> Path | None:
        """Watched during an activation and for as long as orders from one may still be working."""
        live = self.settings.live
        if not live.enabled or live.ibkr_account is None:
            return None
        with self.sessions() as session:
            if live_refusal(session, live.ibkr_account, datetime.now(UTC)) is not None and not any(
                state in WORKING or state is OrderState.PENDING_SUBMIT
                for _, state in oms_queries.orders_with_state(
                    session, live_oms_account(live.ibkr_account), None
                )
            ):
                return None
        return self.settings.home / "run" / f"supervisor-{live_oms_account(live.ibkr_account)}.json"

    def live_status(self) -> LiveStatus:
        """Read-only and without any broker: for the API and the console banner."""
        cfg = self.settings.live
        if not cfg.enabled or cfg.ibkr_account is None:
            return LiveStatus(
                False, cfg.ibkr_account, False, None, "live trading is off in the configuration"
            )
        return LiveService(
            self.settings, self.sessions, self.secrets, self.kill_switch(), _no_oms, _no_snapshot
        ).status()

    def health(self, supervisor_file: Path | None = None) -> HealthReport:
        """OPS-001: read-only health checks (never contacts a broker)."""
        from quantlab.oms.health import run_checks

        return run_checks(
            self.sessions,
            home=self.settings.home,
            kill_switch=self.kill_switch(),
            limits_file=self.settings.risk_limits_file,
            supervisor_file=supervisor_file or self.supervisor_status_file(),
            live_supervisor_file=self._live_supervisor_file(),
            native_dir=self.settings.lean_native_dir,
            launcher=self.settings.engine.lean.launcher,
            now=datetime.now(UTC),
        )

    def alerter(self) -> Alerter:
        """OPS-002: alerts to logs/alerts.jsonl and, if configured, the webhook from the secret store."""
        cfg = self.settings.alerts
        url = self.secrets.get(cfg.webhook_secret).get_secret_value() if cfg.webhook_secret else None
        return Alerter(self.settings.home, webhook_url=url, remind_after_s=cfg.remind_after_s)

    def supervisor_status_file(self) -> Path:
        return self.settings.home / "run" / f"supervisor-{self.settings.paper.oms_account}.json"

    def paper_supervisor(self, session: Session) -> Supervisor:
        """Supervisor for the configured paper account (LIVE-001, DEC-0030)."""
        sup = self.settings.supervisor
        return Supervisor(
            self.paper_oms(session),
            self.sessions,
            self.kill_switch(),
            self.supervisor_status_file(),
            interval_s=sup.interval_s,
            reconcile_every_s=sup.reconcile_every_s,
            equity_every_s=sup.equity_every_s,
            calendar=sup.calendar,
            engage_on_mismatch=sup.engage_kill_switch_on_mismatch,
            equity_quote_max_age_s=sup.equity_quote_max_age_s,
        )

    def live_supervisor(self) -> Supervisor:
        """Live account supervision: same loop as paper, and likewise it never places orders."""
        sup = self.settings.supervisor
        oms = self.live(self.settings.live.supervisor_client_id).oms()
        return Supervisor(
            oms,
            self.sessions,
            self.kill_switch(),
            self.settings.home / "run" / f"supervisor-{oms.account}.json",
            interval_s=sup.interval_s,
            reconcile_every_s=sup.reconcile_every_s,
            equity_every_s=sup.equity_every_s,
            calendar=sup.calendar,
            engage_on_mismatch=True,  # not configurable for real money
            strict=True,
            cash_tolerance=self.settings.live.cash_tolerance,
            equity_quote_max_age_s=sup.equity_quote_max_age_s,
        )

    def ibkr_paper_broker(self) -> IBKRPaperBroker:
        """IBKR paper account adapter (BRK-003): its own client id, paper port only, paper accounts only."""
        from quantlab.brokers.ib_async_trading import IbAsyncTradingClient

        ib = self.settings.brokers.ibkr
        return IBKRPaperBroker(
            IbAsyncTradingClient(),
            host=ib.host,
            port=ib.port_paper,
            client_id=ib.client_id,
            live_port=ib.port_live,
            expected_account=self.settings.paper.ibkr_account,
        )

    def ibkr_paper_check(
        self,
        *,
        port: int | None = None,
        account: str | None = None,
        symbol: str = "SPY",
        place_orders: bool = False,
        fill: bool = False,
        make_client: Any = None,
    ) -> list[dict[str, str]]:
        """Run the IBKR client against a real paper login and report what the gateway does (KI-0075).

        Paper port and paper accounts (DU...) only; ``make_client`` is for tests."""
        from quantlab.brokers.ibkr_check import run_paper_checks

        if make_client is None:
            from quantlab.brokers.ib_async_trading import IbAsyncTradingClient

            make_client = IbAsyncTradingClient
        ib = self.settings.brokers.ibkr
        checks = run_paper_checks(
            make_client,
            host=ib.host,
            port=port if port is not None else ib.port_paper,
            live_port=ib.port_live,
            client_id=ib.client_id,
            second_client_id=self.settings.live.supervisor_client_id,
            expected_account=account or self.settings.paper.ibkr_account,
            symbol=symbol,
            place_orders=place_orders,
            fill=fill,
            run_id=secrets.token_hex(4),
        )
        return [{"name": c.name, "status": c.status, "detail": c.detail} for c in checks]

    # ---- AI (AI-*): read and propose only; keys are read here, quantlab.ai never sees the secret store
    def ai_provider(self) -> Provider:
        cfg = self.settings.ai
        if cfg.provider == "none":
            raise AiNotConfigured(
                "AI is not configured: set [ai] provider (and api_key_ref / model) in quantlab.toml"
            )
        if cfg.provider == "ollama":
            if not cfg.model:
                raise AiNotConfigured("[ai] model is required for ollama")
            return OllamaProvider(cfg.ollama_url, cfg.model)
        if not cfg.api_key_ref:
            raise AiNotConfigured(f"[ai] api_key_ref is required for {cfg.provider}")
        try:
            key = self.secrets.get(cfg.api_key_ref)
        except SecretNotFoundError as exc:
            raise AiNotConfigured(str(exc)) from exc
        if cfg.provider == "anthropic":
            return AnthropicProvider(key, cfg.model)
        if not cfg.model:
            raise AiNotConfigured("[ai] model is required for openai")
        return OpenAIProvider(key, cfg.model)

    def ai_context(self) -> ProjectContext:
        repo = Path(__file__).resolve().parents[2]
        roots = {
            "docs": repo / "docs",
            "code": repo / "src" / "quantlab",
            "examples": repo / "strategies",
            "strategies": self.settings.layout.strategies_dir,
        }
        return ProjectContext(roots, self.settings.layout.logs_dir)

    def ai_proposals(self) -> ProposalStore:
        return ProposalStore(self.settings.home / "ai" / "proposals")

    def ml(self) -> MLService:
        return MLService(self.sessions, self.data, self.settings.layout.models_dir, plugins=self.load_plugins)

    def load_plugins(self) -> list[PluginLoad]:
        """Import the user's extensions (QUANTLAB_HOME/plugins and installed plugin packages), once.

        Called by research, ML and data fetches only; the trading path never loads user plugins."""
        return load_plugins(self.settings.layout.plugins_dir)

    def ai_gateway(self, actor: str) -> ToolGateway:
        def list_models() -> list[dict[str, Any]]:
            return [
                {"name": m.name, "version": m.version, "kind": m.kind, "provenance": m.data_provenance,
                 "metrics": m.json("metrics")}
                for m in self.ml().list_models()
            ]  # fmt: skip

        return build_gateway(
            self.sessions,
            actor=actor,
            context=self.ai_context(),
            registry=self.registry,
            workspace=self.workspace,
            backtests=self.read_only_backtests(),
            catalog=self.data,
            proposals=self.ai_proposals(),
            list_models=list_models,
        )

    def backtests(self, cancel: threading.Event | None = None) -> BacktestService:
        """``cancel``: a background job's cancel flag (CORE-007); stops the engine when set."""
        return BacktestService(self.settings, self.sessions, self.engine, self.registry, cancel=cancel)

    def read_only_backtests(self) -> BacktestService:
        """For queries only: works without a configured engine (running raises BacktestError)."""
        return BacktestService(self.settings, self.sessions, None, self.registry)

    # ---- API token (SEC-003) ---------------------------------------------------------------------
    def api_token(self) -> SecretStr | None:
        try:
            return self.secrets.get(API_TOKEN_REF)
        except SecretNotFoundError:
            return None

    def rotate_api_token(self, actor: str = "owner") -> tuple[SecretStr, str]:
        """Create a new token. Returns (token, storage) where storage is 'keyring' or 'unavailable'."""
        token = SecretStr(secrets.token_urlsafe(32))
        with self.sessions() as session:
            try:
                self.secrets.set(API_TOKEN_REF, token, session=session, actor=actor)
            except SecretError:  # keyring unavailable: nothing stored, audit entry rolled back
                session.rollback()
                return token, "unavailable"
            session.commit()
        return token, "keyring"


def initialize(home: Path | str | None = None, *, secret_store: SecretStore | None = None) -> InitReport:
    """Create (idempotently) the QuantLab home, default config, database and API token. Never overwrites."""
    settings = load_settings(home)
    settings.layout.ensure()
    created_config = False
    if not settings.layout.config_file.exists():
        settings.layout.config_file.write_text(DEFAULT_CONFIG, encoding="utf-8")
        created_config = True
    ctx = AppContext.open(settings.home, configure_logging=False, secret_store=secret_store)
    try:
        revision = current_revision(ctx.db)
        if ctx.api_token() is not None:
            return InitReport(settings.home, created_config, revision, False, "existing")
        token, storage = ctx.rotate_api_token()
        return InitReport(
            settings.home,
            created_config,
            revision,
            True,
            storage,
            token if storage == "unavailable" else None,
        )
    finally:
        ctx.close()
