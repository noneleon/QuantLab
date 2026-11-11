"""Build market-data providers from configuration (DEC-0021).

Switching from Tiingo (development) to IBKR (production) is a configuration change only:

    [market_data]
    historical = "ibkr"
    realtime = "ibkr"
    require_live = true

Strategies are unaffected: backtests read catalog versions (whatever provider filled them) and live trading
will consume ``RealtimeProvider`` quotes through the OMS (Phase 5).
"""

from __future__ import annotations

from sqlalchemy.orm import Session

from quantlab.core.config import Settings
from quantlab.core.secret_store import SecretNotFoundError, SecretStore
from quantlab.data.catalog import DataCatalog
from quantlab.data.market_data import MarketDataError, QuoteGuard, RealtimeProvider
from quantlab.data.providers.base import DataProvider, ProviderError
from quantlab.data.providers.ibkr import IBKRProvider
from quantlab.data.providers.registry import ProviderContext, create_provider, providers


def ibkr_provider(
    settings: Settings, calendar: str = "XNYS", *, live: bool = False, client_id: int | None = None
) -> IBKRProvider:
    """Read-only market-data connection to TWS / IB Gateway (paper port while trading.mode is paper)."""
    from quantlab.data.providers.ib_async_client import IbAsyncClient

    ib = settings.brokers.ibkr
    port = ib.port_live if live else ib.port_paper
    md = settings.market_data
    return IBKRProvider(
        IbAsyncClient(),
        host=ib.host,
        port=port,
        client_id=ib.market_data_client_id if client_id is None else client_id,
        calendar=calendar,
        data_type=md.ibkr_data_type,
        require_live=md.require_live or live,
        stale_after_s=md.stale_after_s,
    )


def historical_provider(
    settings: Settings, secrets: SecretStore, calendar: str, name: str | None = None
) -> DataProvider:
    """The configured (or explicitly named) historical provider, built-in or from a plugin."""
    choice = name or settings.market_data.historical
    return create_provider(choice, ProviderContext(settings, secrets, calendar))


def _tiingo(ctx: ProviderContext) -> DataProvider:
    from quantlab.data.providers.tiingo import API_KEY_REF, TiingoProvider

    try:
        key = ctx.secrets.get(API_KEY_REF)
    except SecretNotFoundError as exc:
        raise ProviderError(
            "Tiingo API key not configured; run `quantlab secret set tiingo/api-key`"
        ) from exc
    return TiingoProvider(key, calendar=ctx.calendar)


def _ibkr(ctx: ProviderContext) -> DataProvider:
    return ibkr_provider(ctx.settings, ctx.calendar)


providers.register("tiingo", _tiingo, builtin=True)
providers.register("ibkr", _ibkr, builtin=True)


def realtime_provider(
    settings: Settings,
    catalog: DataCatalog,
    session: Session,
    *,
    name: str | None = None,
    dataset: str | None = None,
) -> RealtimeProvider:
    """The configured (or explicitly named) real-time provider."""
    choice = name or settings.market_data.realtime
    if choice == "mock":
        source = dataset or settings.market_data.mock_dataset
        if source is None:
            raise MarketDataError("mock streaming needs a dataset (market_data.mock_dataset or --dataset)")
        from quantlab.data.providers.mock_stream import MockStreamingProvider

        frame, version = catalog.read(session, source)
        return MockStreamingProvider(frame, source=f"{source}@{version.content_hash[:12]}")
    if choice == "ibkr":
        return ibkr_provider(settings)
    raise MarketDataError(f"unknown real-time provider {choice!r}")


def quote_guard(settings: Settings, require_live: bool | None = None) -> QuoteGuard:
    return QuoteGuard.for_mode(settings.market_data.require_live if require_live is None else require_live)
