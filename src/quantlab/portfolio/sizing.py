"""Position sizing models (PORT-004). Pure calculators: they return a quantity and never place an order.

Every result is a *proposal*. Orders still pass the OMS and the central risk gate, which may refuse them.
"""

from __future__ import annotations

import math
from dataclasses import dataclass


class SizingError(ValueError):
    pass


@dataclass(frozen=True)
class SizeProposal:
    model: str
    quantity: float  # whole shares unless the caller allows fractions; always >= 0
    notional: float
    fraction_of_equity: float
    note: str = ""


def _positive(**values: float) -> None:
    for name, value in values.items():
        if not math.isfinite(value) or value <= 0:
            raise SizingError(f"{name} must be positive and finite, got {value!r}")


def _result(
    model: str,
    raw: float,
    price: float,
    equity: float,
    *,
    fractional: bool,
    max_fraction: float,
    note: str = "",
) -> SizeProposal:
    if not max_fraction > 0:
        raise SizingError("max_fraction must be positive")
    notes = [note] if note else []
    limit = max_fraction * equity / price
    if raw > limit:
        raw = limit
        notes.append(f"capped at {max_fraction:.0%} of equity")
    quantity = max(raw, 0.0) if fractional else float(math.floor(max(raw, 0.0) + 1e-9))
    return SizeProposal(model, quantity, quantity * price, quantity * price / equity, "; ".join(notes))


def fixed_quantity(
    quantity: float, price: float, equity: float, *, max_fraction: float = 1.0
) -> SizeProposal:
    _positive(quantity=quantity, price=price, equity=equity)
    return _result("fixed_quantity", quantity, price, equity, fractional=True, max_fraction=max_fraction)


def fixed_notional(
    notional: float, price: float, equity: float, *, fractional: bool = False, max_fraction: float = 1.0
) -> SizeProposal:
    _positive(notional=notional, price=price, equity=equity)
    return _result(
        "fixed_notional", notional / price, price, equity, fractional=fractional, max_fraction=max_fraction
    )


def percent_of_equity(
    fraction: float, price: float, equity: float, *, fractional: bool = False, max_fraction: float = 1.0
) -> SizeProposal:
    _positive(fraction=fraction, price=price, equity=equity)
    raw = fraction * equity / price
    return _result("percent_of_equity", raw, price, equity, fractional=fractional, max_fraction=max_fraction)


def volatility_target(
    target_annual_vol: float,
    asset_annual_vol: float,
    price: float,
    equity: float,
    *,
    fractional: bool = False,
    max_fraction: float = 1.0,
) -> SizeProposal:
    """Size so the position alone contributes ``target_annual_vol`` of equity volatility."""
    _positive(
        target_annual_vol=target_annual_vol, asset_annual_vol=asset_annual_vol, price=price, equity=equity
    )
    raw = (target_annual_vol / asset_annual_vol) * equity / price
    return _result("volatility_target", raw, price, equity, fractional=fractional, max_fraction=max_fraction)


def atr_risk(
    risk_fraction: float,
    atr: float,
    atr_multiple: float,
    price: float,
    equity: float,
    *,
    fractional: bool = False,
    max_fraction: float = 1.0,
) -> SizeProposal:
    """Lose about ``risk_fraction`` of equity if a stop ``atr_multiple`` ATRs away is hit (gaps lose more)."""
    _positive(risk_fraction=risk_fraction, atr=atr, atr_multiple=atr_multiple, price=price, equity=equity)
    raw = risk_fraction * equity / (atr * atr_multiple)
    return _result(
        "atr_risk", raw, price, equity, fractional=fractional, max_fraction=max_fraction,
        note="assumes the stop fills at its price",
    )  # fmt: skip


def risk_budget(
    budget: float,
    stop_distance: float,
    price: float,
    equity: float,
    *,
    fractional: bool = False,
    max_fraction: float = 1.0,
) -> SizeProposal:
    """Lose about ``budget`` (currency) if the stop ``stop_distance`` below the price is hit."""
    _positive(budget=budget, stop_distance=stop_distance, price=price, equity=equity)
    return _result(
        "risk_budget", budget / stop_distance, price, equity,
        fractional=fractional, max_fraction=max_fraction,
        note="assumes the stop fills at its price",
    )  # fmt: skip


def capped_kelly(
    win_rate: float,
    payoff_ratio: float,
    price: float,
    equity: float,
    *,
    kelly_fraction: float = 0.25,
    cap: float = 0.2,
    fractional: bool = False,
) -> SizeProposal:
    """Fractional Kelly, capped. A non-positive edge sizes to zero.

    Kelly is very sensitive to its estimated inputs, hence the default quarter Kelly and 20 % cap.
    """
    _positive(payoff_ratio=payoff_ratio, price=price, equity=equity, cap=cap, kelly_fraction=kelly_fraction)
    if not 0 < win_rate < 1:
        raise SizingError("win_rate must be between 0 and 1")
    kelly = win_rate - (1 - win_rate) / payoff_ratio
    if kelly <= 0:
        return SizeProposal("capped_kelly", 0.0, 0.0, 0.0, f"no positive edge (full Kelly {kelly:.3f})")
    raw = kelly * kelly_fraction * equity / price
    return _result(
        "capped_kelly", raw, price, equity, fractional=fractional, max_fraction=cap,
        note=f"full Kelly {kelly:.3f}, applied {kelly_fraction:g}x",
    )  # fmt: skip
