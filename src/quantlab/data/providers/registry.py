"""Historical data providers by name (DATA-023), open to plugins.

    import quantlab as ql
    from quantlab.data.providers.base import LicenseInfo, RawBars

    class MyVendor:
        name = "my-vendor"
        license = LicenseInfo("My Vendor terms of service", redistribution_allowed=False)

        def __init__(self, key, calendar):
            ...

        def fetch_bars(self, request):          # BarRequest: symbols, resolution, start, end
            return RawBars(frame, source="my-vendor")   # frame: symbol, ts, open, high, low, close, volume

    @ql.data_provider("my-vendor")
    def my_vendor(ctx):                          # ProviderContext
        return MyVendor(ctx.secret("my-vendor/api-key"), ctx.calendar)

Then ``quantlab data fetch <dataset> -s SPY --provider my-vendor`` or ``market_data.historical =
"my-vendor"``. Whatever a provider returns goes through the same validation, quarantine and versioning as
every other import; ``ts`` is the bar end in UTC (see ``quantlab.data.schema``).
"""

from __future__ import annotations

from collections.abc import Callable
from dataclasses import dataclass
from typing import Any, TypeVar

from quantlab.core.config import Settings
from quantlab.core.plugins import PluginError, Registry
from quantlab.core.secret_store import SecretError, SecretNotFoundError, SecretStore
from quantlab.data.providers.base import DataProvider, ProviderError

F = TypeVar("F", bound=Callable[..., Any])


@dataclass(frozen=True)
class ProviderContext:
    settings: Settings
    secrets: SecretStore
    calendar: str  # the dataset's trading calendar, e.g. "XNYS"

    def secret(self, name: str) -> str:
        """A secret stored with ``quantlab secret set <name>``; never put keys in a plugin file."""
        name = name.strip("/")
        if name.startswith("live/"):
            raise ProviderError("live trading credentials are not available to data providers")
        try:
            return self.secrets.get(f"secret://quantlab/{name}").get_secret_value()
        except SecretNotFoundError as exc:
            raise ProviderError(
                f"secret {name!r} is not configured; run `quantlab secret set {name}`"
            ) from exc
        except SecretError as exc:
            raise ProviderError(str(exc)) from exc


providers: Registry[Callable[[ProviderContext], DataProvider]] = Registry("data provider")


def data_provider(name: str) -> Callable[[F], F]:
    """Register ``fn(ctx: ProviderContext) -> DataProvider`` as a historical provider."""

    def decorate(fn: F) -> F:
        providers.register(name, fn)
        return fn

    return decorate


def create_provider(name: str, ctx: ProviderContext) -> DataProvider:
    try:
        ext = providers.get(name)
    except PluginError as exc:
        raise ProviderError(str(exc)) from exc
    provider = ext.obj(ctx)
    if not isinstance(provider, DataProvider):
        raise ProviderError(
            f"data provider {name!r} must return an object with name, license and fetch_bars(request)"
        )
    return provider
