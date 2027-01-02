#!/usr/bin/env python3
"""QuantLab v2 Resident Python Strategy Worker (Full QuantConnect Parity Edition)."""

from __future__ import annotations

import importlib.util
import inspect
import json
import os
import sys
import traceback
import types
from dataclasses import dataclass
from typing import Any


@dataclass
class IndicatorPoint:
    value: float


@dataclass
class IndicatorHandle:
    key: str
    _algo: "QCAlgorithm"

    @property
    def is_ready(self) -> bool:
        return bool(self._algo._indicators.get(self.key, {}).get("ready", False))

    @property
    def value(self) -> float:
        return float(self._algo._indicators.get(self.key, {}).get("value", 0.0))

    @property
    def current(self) -> IndicatorPoint:
        return IndicatorPoint(self.value)

    def aux(self, name: str, default: float = 0.0) -> float:
        return float(
            self._algo._indicators.get(self.key, {})
            .get("auxiliary", {})
            .get(name, default)
        )

    @property
    def upper_band(self) -> IndicatorPoint:
        return IndicatorPoint(self.aux("upper"))

    @property
    def middle_band(self) -> IndicatorPoint:
        return IndicatorPoint(self.aux("middle", self.value))

    @property
    def lower_band(self) -> IndicatorPoint:
        return IndicatorPoint(self.aux("lower"))

    @property
    def signal(self) -> IndicatorPoint:
        return IndicatorPoint(self.aux("signal"))

    @property
    def histogram(self) -> IndicatorPoint:
        return IndicatorPoint(self.aux("histogram"))

    @property
    def plus_di(self) -> IndicatorPoint:
        return IndicatorPoint(self.aux("plus_di"))

    @property
    def minus_di(self) -> IndicatorPoint:
        return IndicatorPoint(self.aux("minus_di"))


class MicrostructureView:
    """Real-time O(1) Rust HFT market microstructure metrics hydrated per symbol."""

    def __init__(self, data: dict[str, Any] | None = None):
        d = data or {}
        self.symbol: str = str(d.get("symbol", ""))
        self.bid: float = float(d.get("bid", 0.0))
        self.ask: float = float(d.get("ask", 0.0))
        self.bid_size: float = float(d.get("bid_size", 0.0))
        self.ask_size: float = float(d.get("ask_size", 0.0))
        self.mid_price: float = float(d.get("mid_price", 0.0))
        self.microprice: float = float(d.get("microprice", 0.0))
        self.microprice_div_bps: float = float(d.get("microprice_div_bps", 0.0))
        self.spread_bps: float = float(d.get("spread_bps", 0.0))
        self.obi_l1: float = float(d.get("obi_l1", 0.0))
        self.obi_l5: float = float(d.get("obi_l5", 0.0))
        self.ofi: float = float(d.get("ofi", 0.0))
        self.ofi_zscore: float = float(d.get("ofi_zscore", 0.0))
        self.tfi: float = float(d.get("tfi", 0.0))
        self.vpin: float = float(d.get("vpin", 0.0))
        self.realized_vol_bps: float = float(d.get("realized_vol_bps", 1.0))
        self.kyle_lambda: float = float(d.get("kyle_lambda", 0.0))
        self.tick_rate_hz: float = float(d.get("tick_rate_hz", 0.0))
        self.ticks_seen: int = int(d.get("ticks_seen", 0))


class PositionView:
    def __init__(self, data: dict[str, Any] | None = None):
        d = data or {}
        self.symbol: str = str(d.get("symbol", ""))
        self.quantity: float = float(d.get("quantity", 0.0))
        self.avg_cost: float = float(d.get("avg_cost", 0.0))
        self.average_price: float = self.avg_cost
        self.market_price: float = float(d.get("market_price", 0.0))
        self.unrealized_pnl: float = float(d.get("unrealized_pnl", 0.0))
        self.realized_pnl: float = float(d.get("realized_pnl", 0.0))
        self.market_value: float = float(d.get("market_value", 0.0))

    @property
    def invested(self) -> bool:
        return abs(self.quantity) > 1e-9

    @property
    def Invested(self) -> bool:
        return self.invested

    @property
    def Quantity(self) -> float:
        return self.quantity

    @property
    def AveragePrice(self) -> float:
        return self.avg_cost

    @property
    def Price(self) -> float:
        return self.market_price

    @property
    def is_long(self) -> bool:
        return self.quantity > 1e-9

    @property
    def is_short(self) -> bool:
        return self.quantity < -1e-9


class PortfolioView:
    def __init__(self, data: dict[str, Any] | None = None):
        d = data or {}
        self.cash: float = float(d.get("cash", 0.0))
        self.equity: float = float(d.get("equity", 0.0))
        self.total_portfolio_value: float = self.equity
        self.holdings_value: float = float(d.get("holdings_value", 0.0))
        self.unrealized_pnl: float = float(d.get("unrealized_pnl", 0.0))
        self.realized_pnl: float = float(d.get("realized_pnl", 0.0))
        self.total_fees: float = float(d.get("total_fees", 0.0))
        self.greeks: dict[str, Any] = dict(d.get("portfolio_greeks") or {})
        self.stress_margin_req: float = float(d.get("stress_margin_req", 0.0))
        self.effective_collateral: float = float(d.get("effective_collateral", self.equity))
        self.margin_utilization_pct: float = float(d.get("margin_utilization_pct", 0.0))
        self.liquidation_distance_pct: float = float(d.get("liquidation_distance_pct", 100.0))
        self.tax_lot_summaries: dict[str, dict[str, Any]] = {
            k.upper(): dict(v) for k, v in (d.get("tax_lot_summaries") or {}).items()
        }
        self._positions: dict[str, PositionView] = {
            k.upper(): PositionView(v) for k, v in (d.get("positions") or {}).items()
        }

    def delta(self, underlying: str = "") -> float:
        u = str(underlying).strip().upper()
        if not u:
            return float(self.greeks.get("net_delta_dollars", 0.0))
        by_u = self.greeks.get("by_underlying") or {}
        return float((by_u.get(u) or {}).get("net_delta_dollars", 0.0))

    @property
    def invested(self) -> bool:
        return any(p.invested for p in self._positions.values())

    def __getitem__(self, symbol: str) -> PositionView:
        key = str(symbol).upper()
        return self._positions.get(key, PositionView({"symbol": key}))

    def keys(self):
        return self._positions.keys()


class BarData:
    def __init__(self, raw: dict[str, Any]):
        self.symbol: str = str(raw["symbol"]).upper()
        self.ts_ns: int = int(raw["ts_ns"])
        self.open: float = float(raw["open"])
        self.high: float = float(raw["high"])
        self.low: float = float(raw["low"])
        self.close: float = float(raw["close"])
        self.price: float = self.close
        self.value: float = self.close
        self.volume: float = float(raw["volume"])


class TickData:
    def __init__(self, raw: dict[str, Any]):
        self.symbol: str = str(raw["symbol"]).upper()
        self.ts_ns: int = int(raw["ts_ns"])
        self.price: float = float(raw["price"])
        self.value: float = self.price
        self.open: float = self.price
        self.high: float = self.price
        self.low: float = self.price
        self.close: float = self.price
        self.size: float = float(raw["size"])
        self.volume: float = self.size
        self.bid: float = float(raw["bid"])
        self.ask: float = float(raw["ask"])
        self.bid_size: float = float(raw["bid_size"])
        self.ask_size: float = float(raw["ask_size"])
        self.spread: float = self.ask - self.bid


class SliceData(dict):
    def __init__(self, bar: BarData | None = None, tick: TickData | None = None):
        super().__init__()
        self.bar = bar
        self.tick = tick
        if bar is not None:
            self[bar.symbol] = bar
        if tick is not None:
            self[tick.symbol] = tick

    def contains_key(self, symbol: str) -> bool:
        return str(symbol).upper() in self

    def __contains__(self, symbol: object) -> bool:
        return super().__contains__(str(symbol).upper())

    def __getitem__(self, symbol: str) -> Any:
        return super().__getitem__(str(symbol).upper())


class ObjectStoreView:
    def __init__(self, algo: "QCAlgorithm"):
        self._algo = algo

    def contains_key(self, key: str) -> bool:
        return key in self._algo._object_store

    def read(self, key: str, default: str = "") -> str:
        return self._algo._object_store.get(key, default)

    def save(self, key: str, value: str) -> None:
        self._algo._object_store[key] = str(value)
        self._algo._actions.append({"action": "store_set", "key": key, "value": str(value)})


class Resolution:
    TICK = "tick"
    SECOND = "second"
    MINUTE = "minute"
    HOUR = "hour"
    DAILY = "daily"


class _DateRules:
    def every_day(self, _symbol: str | None = None) -> str:
        return "every_trading_day"

    def week_start(self, _symbol: str | None = None) -> str:
        return "week_start"

    def week_end(self, _symbol: str | None = None) -> str:
        return "week_end"

    def month_start(self, _symbol: str | None = None) -> str:
        return "month_start"

    def month_end(self, _symbol: str | None = None) -> str:
        return "month_end"


class _TimeRules:
    def after_market_open(self, _symbol_or_mins: Any = 0, minutes: int | None = None) -> str:
        mins = int(minutes if minutes is not None else _symbol_or_mins)
        return f"after_open:{max(0, mins)}"

    def before_market_close(self, _symbol_or_mins: Any = 0, minutes: int | None = None) -> str:
        mins = int(minutes if minutes is not None else _symbol_or_mins)
        return f"before_close:{max(0, mins)}"

    def at(self, hour: int, minute: int = 0) -> str:
        return f"at:{int(hour):02d}:{int(minute):02d}"


class _ScheduleManager:
    def __init__(self, algo: "QCAlgorithm") -> None:
        self._algo = algo

    def on(
        self,
        date_rule: str,
        time_rule: str,
        callback: Any,
        name: str | None = None,
        calendar: str | None = None,
    ) -> None:
        rule_name = (
            name
            or getattr(callback, "__name__", None)
            or f"rule_{len(self._algo._schedule_callbacks)}"
        )
        self._algo.schedule_rule(
            rule_name, date_rule, time_rule, calendar=calendar, callback=callback
        )


class QCAlgorithm:
    """Base class for dynamic QuantLab Python strategies (QuantConnect-compatible API)."""

    def __init__(self) -> None:
        self._parameters: dict[str, Any] = {}
        self._indicators: dict[str, dict[str, Any]] = {}
        self._microstructure: dict[str, dict[str, Any]] = {}
        self._pending_indicators: list[dict[str, Any]] = []
        self._actions: list[dict[str, Any]] = []
        self._last_prices: dict[str, float] = {}
        self._object_store: dict[str, str] = {}
        self._history: dict[str, list[dict[str, Any]]] = {}
        self._history_cap: int = 2048
        self._pit_fundamentals: list[dict[str, Any]] = []
        self._pit_earnings: list[dict[str, Any]] = []
        self._schedule_callbacks: dict[str, Any] = {}
        self._universe_selector: Any = None
        self.date_rules = _DateRules()
        self.time_rules = _TimeRules()
        self.schedule = _ScheduleManager(self)
        self.portfolio: PortfolioView = PortfolioView()
        self.object_store: ObjectStoreView = ObjectStoreView(self)
        self.ts_ns: int = 0
        self.is_warming_up: bool = False

    def initialize(self) -> None:
        pass

    def on_data(self, data: SliceData) -> None:
        pass

    def on_bar(self, bar: BarData) -> None:
        pass

    def on_tick(self, tick: TickData) -> None:
        pass

    def on_orderbook(self, book: dict[str, Any]) -> None:
        pass

    def on_option_chain(self, chain: dict[str, Any]) -> None:
        pass

    def on_consolidated_bar(self, period_secs: int, bar: BarData) -> None:
        pass

    def on_schedule(self, name: str) -> None:
        pass

    def on_universe_selection(self, candidates: list[dict[str, Any]]) -> list[str] | None:
        if self._universe_selector is not None:
            return self._universe_selector(candidates)
        return None

    def on_securities_changed(self, added: list[str], removed: list[str]) -> None:
        pass

    def on_order_event(self, order: dict[str, Any]) -> None:
        pass

    def on_end_of_algorithm(self) -> None:
        pass

    def get_parameter(self, key: str, default: Any = None) -> Any:
        val = self._parameters.get(key)
        return default if val is None else val

    def add_equity(self, symbol: str, resolution: str = Resolution.MINUTE) -> str:
        return symbol.upper()

    def add_crypto(self, symbol: str, resolution: str = Resolution.MINUTE) -> str:
        return symbol.upper()

    def set_calendar(self, calendar: str) -> None:
        self._actions.append({"action": "set_calendar", "calendar": str(calendar)})

    def history(
        self,
        symbols: str | list[str],
        periods: int,
        resolution: str = Resolution.MINUTE,
    ) -> Any:
        """Returns trailing `periods` OHLCV dicts for a symbol (list) or multiple symbols (dict)."""
        n = max(0, int(periods))
        res_s = str(resolution or "minute").lower()
        target_sec = {"tick": 0, "second": 1, "minute": 60, "hour": 3600, "daily": 86400, "day": 86400}.get(
            res_s, 60
        )

        def _fetch_one(sym: str) -> list[dict[str, Any]]:
            key = str(sym).upper()
            raw = self._history.get(key, [])
            if not raw or n == 0:
                return []
            if target_sec <= 60 or len(raw) < 2:
                return [dict(b) for b in raw[-n:]]
            dt_ns = max(1, int(raw[1]["ts_ns"]) - int(raw[0]["ts_ns"]))
            tp_ns = target_sec * 1_000_000_000
            if tp_ns <= dt_ns * 2:
                return [dict(b) for b in raw[-n:]]
            out: list[dict[str, Any]] = []
            cur_bucket = None
            for b in raw:
                bk = int(b["ts_ns"]) // tp_ns
                if bk == cur_bucket and out:
                    last = out[-1]
                    last["high"] = max(last["high"], b["high"])
                    last["low"] = min(last["low"], b["low"])
                    last["close"] = b["close"]
                    last["volume"] += b["volume"]
                else:
                    cur_bucket = bk
                    out.append(
                        {
                            "symbol": key,
                            "ts_ns": bk * tp_ns,
                            "open": b["open"],
                            "high": b["high"],
                            "low": b["low"],
                            "close": b["close"],
                            "volume": b["volume"],
                        }
                    )
            return out[-n:]

        if isinstance(symbols, str):
            return _fetch_one(symbols)
        return {str(s).upper(): _fetch_one(s) for s in symbols}

    def history_columnar(
        self,
        symbols: str | list[str],
        periods: int,
    ) -> dict[str, Any]:
        """Returns contiguous columnar OHLCV arrays (ts_ns, open, high, low, close, volume) for zero-copy analytics."""
        def _cols(rows: list[dict[str, Any]]) -> dict[str, list[Any]]:
            return {
                "ts_ns": [int(r["ts_ns"]) for r in rows],
                "open": [float(r["open"]) for r in rows],
                "high": [float(r["high"]) for r in rows],
                "low": [float(r["low"]) for r in rows],
                "close": [float(r["close"]) for r in rows],
                "volume": [float(r["volume"]) for r in rows],
            }

        res = self.history(symbols, periods)
        if isinstance(symbols, str):
            return _cols(res)
        return {sym: _cols(rows) for sym, rows in res.items()}

    def fundamental(self, symbol: str) -> dict[str, Any] | None:
        """Returns the latest point-in-time fundamental record with filing_ts_ns <= self.ts_ns."""
        sym = str(symbol).strip().upper()
        best: dict[str, Any] | None = None
        best_ts = -1
        for rec in self._pit_fundamentals:
            if str(rec.get("symbol", "")).strip().upper() != sym:
                continue
            fts = int(rec.get("filing_ts_ns", 0))
            if fts <= self.ts_ns and fts >= best_ts:
                best = rec
                best_ts = fts
        return dict(best) if best is not None else None

    def earnings(self, symbol: str) -> dict[str, Any]:
        """Returns point-in-time upcoming/latest earnings info for symbol at self.ts_ns."""
        sym = str(symbol).strip().upper()
        next_ev: dict[str, Any] | None = None
        next_ts: int | None = None
        last_ev: dict[str, Any] | None = None
        last_ts: int = -1
        for ev in self._pit_earnings:
            if str(ev.get("symbol", "")).strip().upper() != sym:
                continue
            ats = int(ev.get("announce_ts_ns", 0))
            if ats >= self.ts_ns:
                if next_ts is None or ats < next_ts:
                    next_ts = ats
                    next_ev = ev
            elif ats >= last_ts:
                last_ts = ats
                last_ev = ev
        days_to_next: int | None = None
        if next_ts is not None:
            import math
            days_to_next = int(math.ceil((next_ts - self.ts_ns) / 86_400_000_000_000.0))
        last_surprise = None
        if last_ev is not None:
            sp = last_ev.get("surprise_pct")
            if sp is not None:
                last_surprise = float(sp)
            elif last_ev.get("eps_actual") is not None and last_ev.get("eps_estimate") is not None:
                est = float(last_ev["eps_estimate"])
                if abs(est) > 1e-9:
                    last_surprise = ((float(last_ev["eps_actual"]) - est) / abs(est)) * 100.0
        return {
            "next_event": dict(next_ev) if next_ev is not None else None,
            "days_to_next": days_to_next,
            "last_event": dict(last_ev) if last_ev is not None else None,
            "last_surprise_pct": last_surprise,
        }

    # --- Consolidators, Calendars, Schedules & Dynamic Universe ---
    def consolidate(self, symbol: str, period_secs: int) -> None:
        self._actions.append(
            {
                "action": "register_consolidator",
                "symbol": str(symbol).upper(),
                "period_secs": max(1, int(period_secs)),
            }
        )

    def schedule_every(self, every_n_bars: int, name: str = "rebalance") -> None:
        self._actions.append(
            {
                "action": "schedule_interval",
                "every_n_bars": max(1, int(every_n_bars)),
                "name": str(name),
            }
        )

    def schedule_rule(
        self,
        name: str,
        date_rule: str,
        time_rule: str,
        calendar: str | None = None,
        callback: Any = None,
    ) -> None:
        rule_name = str(name)
        if callback is not None:
            self._schedule_callbacks[rule_name] = callback
        self._actions.append(
            {
                "action": "register_schedule_rule",
                "name": rule_name,
                "date_rule": str(date_rule),
                "time_rule": str(time_rule),
                "calendar": str(calendar) if calendar else None,
            }
        )

    def add_universe(
        self,
        selector_fn: Any = None,
        lookback_bars: int = 20,
        top_n: int | None = None,
        min_dollar_volume: float | None = None,
        max_volatility_pct: float | None = None,
        min_market_cap: float | None = None,
        sectors: list[str] | None = None,
        max_pe: float | None = None,
        exclude_upcoming_earnings_days: int | None = None,
    ) -> None:
        if callable(selector_fn):
            self._universe_selector = selector_fn
        sec_list = [str(s).strip().lower() for s in (sectors or []) if str(s).strip()]
        self._actions.append(
            {
                "action": "register_universe",
                "lookback_bars": max(2, int(lookback_bars)),
                "top_n": int(top_n) if top_n is not None and top_n > 0 else None,
                "min_dollar_volume": float(min_dollar_volume) if min_dollar_volume is not None else None,
                "max_volatility_pct": float(max_volatility_pct) if max_volatility_pct is not None else None,
                "min_market_cap": float(min_market_cap) if min_market_cap is not None and min_market_cap > 0 else None,
                "sectors": sec_list,
                "max_pe": float(max_pe) if max_pe is not None and max_pe > 0 else None,
                "exclude_upcoming_earnings_days": (
                    int(exclude_upcoming_earnings_days)
                    if exclude_upcoming_earnings_days is not None and exclude_upcoming_earnings_days > 0
                    else None
                ),
            }
        )

    register_universe = add_universe

    def onnx_bind(
        self,
        alias: str,
        model_path: str,
        features: list[str],
        seq_len: int | None = None,
    ) -> None:
        """Registers a declarative Rust-side ONNX model (flat [1, F] or rolling [1, T, F] sequence)."""
        act: dict[str, Any] = {
            "action": "onnx_bind",
            "alias": str(alias).strip().lower(),
            "model_path": str(model_path),
            "features": [str(f) for f in features],
        }
        if seq_len is not None and int(seq_len) >= 2:
            act["seq_len"] = int(seq_len)
        self._actions.append(act)

    def onnx_score(
        self,
        alias: str,
        default: float = 0.0,
        symbol: str | None = None,
        head: str | None = None,
    ) -> float:
        """Reads the latest native Rust ONNX inference score or named multi-head output."""
        al = str(alias).strip().lower()
        candidates: list[str] = []
        if symbol and head:
            candidates.append(f"onnx:{al}:{str(symbol).strip().upper()}:{str(head).strip()}")
        if head:
            candidates.append(f"onnx:{al}:{str(head).strip()}")
        if symbol:
            candidates.append(f"onnx:{al}:{str(symbol).strip().upper()}")
        candidates.append(f"onnx:{al}")
        for key in candidates:
            entry = self._indicators.get(key)
            if entry and entry.get("ready", False):
                return float(entry.get("value", default))
        return float(default)

    def onnx_predict_seq(
        self,
        alias: str,
        symbol: str | None = None,
        head: str | None = None,
        default: float = 0.0,
    ) -> float:
        """Reads the latest rolling [1, T, F] sequence ONNX prediction head evaluated natively in Rust."""
        return self.onnx_score(alias, default=default, symbol=symbol, head=head)

    def onnx_outputs(self, alias: str, symbol: str | None = None) -> dict[str, float]:
        """Returns all ready named multi-head outputs for `alias` (optionally scoped to `symbol`)."""
        al = str(alias).strip().lower()
        out: dict[str, float] = {}
        if symbol:
            sym = str(symbol).strip().upper()
            prefix = f"onnx:{al}:{sym}:"
            for k, entry in self._indicators.items():
                if k.startswith(prefix) and entry and entry.get("ready", False):
                    out[k[len(prefix) :]] = float(entry.get("value", 0.0))
            if out:
                return out
        prefix = f"onnx:{al}:"
        for k, entry in self._indicators.items():
            if k.startswith(prefix) and entry and entry.get("ready", False):
                rest = k[len(prefix) :]
                if ":" not in rest:
                    out[rest] = float(entry.get("value", 0.0))
        return out

    # --- 21 Native Rust Indicators ---
    def _reg_p(self, kind: str, symbol: str, period: int) -> IndicatorHandle:
        sym = symbol.upper()
        p = max(1, int(period))
        self._pending_indicators.append({"kind": kind, "symbol": sym, "period": p})
        return IndicatorHandle(f"{kind}:{sym}:{p}", self)

    def sma(self, symbol: str, period: int) -> IndicatorHandle:
        return self._reg_p("sma", symbol, period)

    def ema(self, symbol: str, period: int) -> IndicatorHandle:
        return self._reg_p("ema", symbol, period)

    def dema(self, symbol: str, period: int) -> IndicatorHandle:
        return self._reg_p("dema", symbol, period)

    def tema(self, symbol: str, period: int) -> IndicatorHandle:
        return self._reg_p("tema", symbol, period)

    def wma(self, symbol: str, period: int) -> IndicatorHandle:
        return self._reg_p("wma", symbol, period)

    def rsi(self, symbol: str, period: int = 14) -> IndicatorHandle:
        return self._reg_p("rsi", symbol, period)

    def stoch(self, symbol: str, period: int = 14, d_period: int = 3) -> IndicatorHandle:
        sym = symbol.upper()
        p, d = max(1, int(period)), max(1, int(d_period))
        self._pending_indicators.append(
            {"kind": "stoch", "symbol": sym, "period": p, "d_period": d}
        )
        return IndicatorHandle(f"stoch:{sym}:{p}:{d}", self)

    def willr(self, symbol: str, period: int = 14) -> IndicatorHandle:
        return self._reg_p("willr", symbol, period)

    def cci(self, symbol: str, period: int = 20) -> IndicatorHandle:
        return self._reg_p("cci", symbol, max(2, int(period)))

    def roc(self, symbol: str, period: int = 12) -> IndicatorHandle:
        return self._reg_p("roc", symbol, period)

    def mom(self, symbol: str, period: int = 10) -> IndicatorHandle:
        return self._reg_p("mom", symbol, period)

    def bb(self, symbol: str, period: int = 20, k: float = 2.0) -> IndicatorHandle:
        sym = symbol.upper()
        p = max(2, int(period))
        kf = float(k)
        self._pending_indicators.append({"kind": "bb", "symbol": sym, "period": p, "k": kf})
        return IndicatorHandle(f"bb:{sym}:{p}:{kf:.2f}", self)

    def keltner(self, symbol: str, period: int = 20, mult: float = 1.5) -> IndicatorHandle:
        sym = symbol.upper()
        p = max(2, int(period))
        mf = float(mult)
        self._pending_indicators.append({"kind": "keltner", "symbol": sym, "period": p, "k": mf})
        return IndicatorHandle(f"keltner:{sym}:{p}:{mf:.2f}", self)

    def donchian(self, symbol: str, period: int = 20) -> IndicatorHandle:
        return self._reg_p("donchian", symbol, period)

    def macd(self, symbol: str, fast: int = 12, slow: int = 26, signal: int = 9) -> IndicatorHandle:
        sym = symbol.upper()
        f, s, sig = max(1, int(fast)), max(1, int(slow)), max(1, int(signal))
        self._pending_indicators.append(
            {"kind": "macd", "symbol": sym, "fast": f, "slow": s, "signal": sig}
        )
        return IndicatorHandle(f"macd:{sym}:{f}:{s}:{sig}", self)

    def atr(self, symbol: str, period: int = 14) -> IndicatorHandle:
        return self._reg_p("atr", symbol, period)

    def adx(self, symbol: str, period: int = 14) -> IndicatorHandle:
        return self._reg_p("adx", symbol, max(2, int(period)))

    def stddev(self, symbol: str, period: int = 20) -> IndicatorHandle:
        return self._reg_p("stddev", symbol, max(2, int(period)))

    def zscore(self, symbol: str, period: int = 20) -> IndicatorHandle:
        return self._reg_p("zscore", symbol, max(2, int(period)))

    def vwap(self, symbol: str) -> IndicatorHandle:
        sym = symbol.upper()
        self._pending_indicators.append({"kind": "vwap", "symbol": sym})
        return IndicatorHandle(f"vwap:{sym}", self)

    def rolling_vwap(self, symbol: str, period: int = 20) -> IndicatorHandle:
        return self._reg_p("rolling_vwap", symbol, max(1, int(period)))

    def obv(self, symbol: str) -> IndicatorHandle:
        sym = symbol.upper()
        self._pending_indicators.append({"kind": "obv", "symbol": sym})
        return IndicatorHandle(f"obv:{sym}", self)

    # --- Trading & Advanced Orders ---
    def set_holdings(self, symbol: str, target_weight: float, tag: str = "") -> None:
        self._actions.append(
            {
                "action": "set_holdings",
                "symbol": str(symbol).upper(),
                "target_weight": float(target_weight),
                "tag": str(tag),
            }
        )

    def rebalance_portfolio(self, weights: dict[str, float], tag: str = "rebalance") -> None:
        self._actions.append(
            {
                "action": "rebalance_portfolio",
                "targets": {str(k).upper(): float(v) for k, v in weights.items()},
                "tag": str(tag),
            }
        )

    @staticmethod
    def _project_simplex_box(scores: list[float], target: float, max_w: float) -> list[float]:
        """Exact Euclidean/proportional projection onto {0 <= w_i <= max_w, sum(w) == min(target, n*max_w)}."""
        n = len(scores)
        if n == 0 or target <= 0.0 or max_w <= 0.0:
            return [0.0] * n
        eff_target = min(float(target), n * float(max_w))
        pos = [max(0.0, float(s)) for s in scores]
        if sum(pos) <= 1e-12:
            pos = [1.0] * n
        scale = eff_target / sum(pos)
        base = [p * scale for p in pos]
        # Water-filling bisection for lambda such that sum(clamp(base_i - lambda, 0, max_w)) == eff_target
        lo = min(b - max_w for b in base) - 1.0
        hi = max(base) + 1.0
        for _ in range(64):
            mid = 0.5 * (lo + hi)
            s = sum(min(max_w, max(0.0, b - mid)) for b in base)
            if s > eff_target:
                lo = mid
            else:
                hi = mid
        lam = 0.5 * (lo + hi)
        return [min(max_w, max(0.0, b - lam)) for b in base]

    def optimize_equity_basket(
        self,
        alphas: dict[str, float],
        mandate: str = "dollar_neutral_long_short",
        gross_leverage: float = 2.0,
        max_weight: float = 0.25,
        sectors: dict[str, str] | None = None,
        betas: dict[str, float] | None = None,
        prev_weights: dict[str, float] | None = None,
        turnover_penalty: float = 0.0,
        max_sector_net_weight: float | None = None,
        max_adv_pct: float | None = None,
        impact_coeff: float = 0.0,
        borrow_rates_bps: dict[str, float] | None = None,
        default_borrow_rate_bps: float = 0.0,
        tax_aware: bool | None = None,
        short_term_tax_rate: float = 0.37,
        long_term_tax_rate: float = 0.20,
        black_litterman: dict[str, Any] | None = None,
    ) -> dict[str, float]:
        """Converts cross-sectional alpha scores into box-constrained equity weights without violating max_weight."""
        if len(alphas) < 2:
            return {k.upper(): 0.0 for k in alphas}
        syms = sorted(k.upper() for k in alphas)
        raw = [float(alphas.get(k, alphas.get(k.lower(), 0.0))) for k in syms]
        mode = str(mandate).strip().lower()
        n = len(syms)
        cap_w = max(1e-6, float(max_weight))
        eq = max(1.0, float(getattr(self.portfolio, "equity", 100000.0) or 100000.0))

        # Auto-compute rolling 60-bar Ledoit-Wolf shrunk covariance from self._history when >= 20 bars overlap.
        close_vecs: list[list[float]] = []
        for s in syms:
            bars = self._history.get(s) or []
            close_vecs.append([float(b.get("close", 0.0)) for b in bars[-61:]])
        min_len = min((len(v) for v in close_vecs), default=0)
        cov = [[0.04 if i == j else 0.0 for j in range(n)] for i in range(n)]
        if min_len >= 21:
            t = min_len - 1
            rets: list[list[float]] = []
            for v in close_vecs:
                tail = v[-(t + 1) :]
                rets.append(
                    [
                        max(-0.95, min(5.0, (tail[k + 1] / tail[k]) - 1.0)) if tail[k] > 1e-12 else 0.0
                        for k in range(t)
                    ]
                )
            means = [sum(r) / t for r in rets]
            cen = [[r[k] - means[i] for k in range(t)] for i, r in enumerate(rets)]
            samp = [[sum(cen[i][k] * cen[j][k] for k in range(t)) / t for j in range(n)] for i in range(n)]
            vars_i = [max(1e-12, samp[i][i]) for i in range(n)]
            stds = [v ** 0.5 for v in vars_i]
            pair_sum = 0.0
            pair_cnt = 0
            for i in range(n):
                for j in range(i + 1, n):
                    pair_sum += max(-0.999, min(0.999, samp[i][j] / (stds[i] * stds[j])))
                    pair_cnt += 1
            r_bar = max(-0.95, min(0.95, pair_sum / pair_cnt)) if pair_cnt > 0 else 0.0
            target = [[vars_i[i] if i == j else r_bar * stds[i] * stds[j] for j in range(n)] for i in range(n)]
            delta = 0.25 if n >= t else 0.15
            cov = [[(delta * target[i][j] + (1.0 - delta) * samp[i][j]) * 252.0 for j in range(n)] for i in range(n)]

        # Optional Black-Litterman Woodbury posterior blending.
        if isinstance(black_litterman, dict):
            tau = max(1e-6, float(black_litterman.get("tau", 0.05)))
            ra_delta = max(1e-4, float(black_litterman.get("risk_aversion_delta", 2.5)))
            mkt_in = black_litterman.get("market_weights") or {}
            w_mkt = [max(0.0, float(mkt_in.get(s, mkt_in.get(s.lower(), 0.0)) or 0.0)) for s in syms]
            s_mkt = sum(w_mkt)
            w_mkt = [x / s_mkt for x in w_mkt] if s_mkt > 1e-12 else [1.0 / n] * n
            pi = [ra_delta * sum(cov[i][j] * w_mkt[j] for j in range(n)) for i in range(n)]
            views = black_litterman.get("views") or []
            mu_bl = list(pi)
            for vw in views:
                if not isinstance(vw, dict):
                    continue
                v_assets = vw.get("assets") or {}
                p_row = [float(v_assets.get(s, v_assets.get(s.lower(), 0.0)) or 0.0) for s in syms]
                if all(abs(x) <= 1e-15 for x in p_row):
                    continue
                s_p = [sum((tau * cov[i][j]) * p_row[j] for j in range(n)) for i in range(n)]
                prior_v = max(1e-12, sum(p_row[i] * s_p[i] for i in range(n)))
                om = vw.get("variance")
                if om is not None:
                    om_f = float(om)
                    if om_f > 1e30:
                        continue
                else:
                    conf = max(1e-9, min(1.0, float(vw.get("confidence", 0.5))))
                    om_f = ((1.0 - conf) / conf) * prior_v
                denom = prior_v + max(0.0, om_f)
                q_val = float(vw.get("expected_return", 0.0))
                p_pi = sum(p_row[i] * mu_bl[i] for i in range(n))
                gain = (q_val - p_pi) / max(1e-15, denom)
                mu_bl = [mu_bl[i] + s_p[i] * gain for i in range(n)]
            blend = float(black_litterman.get("alpha_blend_weight", 0.0))
            raw = [mu_bl[i] + blend * raw[i] for i in range(n)]

        # Resolve per-symbol prev_weight and open tax-lot summaries from self.portfolio.
        tax_map = getattr(self.portfolio, "tax_lot_summaries", {}) or {}
        use_tax = bool(tax_map) if tax_aware is None else bool(tax_aware)
        pw_vec: list[float] = []
        wash_locked: dict[str, tuple[float | None, float | None]] = {}
        for i, s in enumerate(syms):
            if prev_weights and (s in prev_weights or s.lower() in prev_weights):
                pw = float(prev_weights.get(s, prev_weights.get(s.lower(), 0.0)) or 0.0)
            else:
                pos = self.portfolio[s]
                pw = (pos.market_value / eq) if pos.invested else 0.0
            pw_vec.append(pw)
            tsum = tax_map.get(s) or {}
            st_bps = float(tsum.get("unrealized_st_gain_bps", 0.0))
            lt_bps = float(tsum.get("unrealized_lt_gain_bps", 0.0))
            ws_flag = bool(tsum.get("wash_sale_restricted", False))
            if ws_flag:
                if pw <= 0.0:
                    wash_locked[s] = (None, 0.0)
                elif st_bps + lt_bps < 0.0:
                    wash_locked[s] = (pw, pw)
                else:
                    wash_locked[s] = (None, pw)
            elif use_tax and pw > 1e-9:
                tax_u = float(short_term_tax_rate) * (st_bps * 1e-4) + float(long_term_tax_rate) * (lt_bps * 1e-4)
                raw[i] += tax_u
            b_bps = (
                float(borrow_rates_bps.get(s, borrow_rates_bps.get(s.lower(), default_borrow_rate_bps)))
                if borrow_rates_bps
                else float(default_borrow_rate_bps)
            )
            if b_bps > 0.0 and raw[i] < 0.0:
                raw[i] = min(0.0, raw[i] + b_bps * 1e-4)

        if min_len >= 21:
            max_var = max((cov[i][i] for i in range(n)), default=0.04)
            step = max(1e-3, min(1.0, 0.25 / max(1e-4, max_var)))
            w_est = [1.0 / n if mode == "long_only" else raw[i] - sum(raw) / n for i in range(n)]
            for _ in range(12):
                grads = [sum(cov[i][j] * w_est[j] for j in range(n)) - raw[i] for i in range(n)]
                if impact_coeff > 0.0:
                    for i, s in enumerate(syms):
                        bars = (self._history.get(s) or [])[-20:]
                        adv_u = (
                            sum(float(b.get("close", 0.0)) * float(b.get("volume", 0.0)) for b in bars) / len(bars)
                            if bars
                            else 10.0 * eq
                        )
                        dw = w_est[i] - pw_vec[i]
                        if abs(dw) > 1e-9 and adv_u > 0.0:
                            imp_s = float(impact_coeff) * (max(1e-8, cov[i][i]) ** 0.5) * ((eq / adv_u) ** 0.5)
                            grads[i] += 1.5 * imp_s * (1.0 if dw > 0.0 else -1.0) * (abs(dw) ** 0.5)
                w_est = [w_est[i] - step * grads[i] for i in range(n)]
            raw = w_est

        # Apply optional L1 turnover shrinkage toward prev_weights before projection.
        if (prev_weights or any(abs(p) > 1e-9 for p in pw_vec)) and turnover_penalty > 0.0:
            tp = max(0.0, float(turnover_penalty))
            for i in range(n):
                pw = pw_vec[i]
                if abs(raw[i]) < tp and abs(pw) > 1e-6:
                    raw[i] = 0.0
                elif pw > 0:
                    raw[i] += 0.5 * tp
                elif pw < 0:
                    raw[i] -= 0.5 * tp

        # Auto-read PIT GICS sectors from self.fundamental(sym) when caller omits sectors.
        sec_map: dict[str, str] = {}
        for s in syms:
            if sectors and (s in sectors or s.lower() in sectors):
                sec_map[s] = str(sectors.get(s, sectors.get(s.lower(), "unknown"))).lower()
            else:
                fund = self.fundamental(s)
                if isinstance(fund, dict) and fund.get("sector"):
                    sec_map[s] = str(fund["sector"]).lower()
                else:
                    sec_map[s] = "unknown"

        if mode == "long_only":
            shift = min(raw)
            pos_scores = [max(1e-6, a - shift + 1e-6) for a in raw]
            proj = self._project_simplex_box(pos_scores, 1.0, cap_w)
            out = {syms[i]: proj[i] for i in range(n)}
        else:
            mean_a = sum(raw) / n
            centered = [a - mean_a for a in raw]
            if mode in ("active_extension_13030", "130_30", "130/30"):
                t_long, t_short = 1.30, 0.30
            else:
                t_long = 0.5 * max(0.1, float(gross_leverage))
                t_short = 0.5 * max(0.1, float(gross_leverage))
            pos_idx = [i for i, c in enumerate(centered) if c > 0]
            neg_idx = [i for i, c in enumerate(centered) if c < 0]
            if not pos_idx:
                pos_idx = [0]
            if not neg_idx:
                neg_idx = [n - 1]
            # Keep box bounds feasible: if target > leg_len * cap_w, projection caps strictly at cap_w.
            pos_w = self._project_simplex_box([max(1e-6, centered[i]) for i in pos_idx], t_long, cap_w)
            neg_w = self._project_simplex_box([max(1e-6, -centered[i]) for i in neg_idx], t_short, cap_w)
            out = {s: 0.0 for s in syms}
            for i, w in zip(pos_idx, pos_w):
                out[syms[i]] = w
            for i, w in zip(neg_idx, neg_w):
                out[syms[i]] = -w

        # Optional GICS sector net cap enforcement (strictly preserves |w_i| <= cap_w).
        if max_sector_net_weight is not None and max_sector_net_weight > 0.0:
            sec_cap = float(max_sector_net_weight)
            by_sec: dict[str, list[str]] = {}
            for s in syms:
                by_sec.setdefault(sec_map[s], []).append(s)
            for members in by_sec.values():
                net_s = sum(out[s] for s in members)
                if abs(net_s) > sec_cap and abs(net_s) > 1e-12:
                    factor = sec_cap / abs(net_s)
                    for s in members:
                        out[s] *= factor

        # Optional portfolio beta soft-scaling when betas are explicitly provided.
        if betas:
            p_beta = sum(out[s] * float(betas.get(s, betas.get(s.lower(), 1.0))) for s in syms)
            if mode in ("dollar_neutral_long_short", "dollar_neutral", "long_short") and abs(p_beta) > 0.25:
                # Dampen dominant leg proportionally without exceeding cap_w.
                pos_b = sum(out[s] * float(betas.get(s, 1.0)) for s in syms if out[s] > 0)
                neg_b = sum(-out[s] * float(betas.get(s, 1.0)) for s in syms if out[s] < 0)
                if pos_b > neg_b and pos_b > 1e-12:
                    scale = max(0.25, neg_b / pos_b)
                    for s in syms:
                        if out[s] > 0:
                            out[s] *= scale
                elif neg_b > pos_b and neg_b > 1e-12:
                    scale = max(0.25, pos_b / neg_b)
                    for s in syms:
                        if out[s] < 0:
                            out[s] *= scale

        # Clamp strictly against floating-point overshoot, IRS 30-day wash-sale locks, and optional ADV cap.
        for s in syms:
            w = max(-cap_w, min(cap_w, out[s]))
            if s in wash_locked:
                lo_ws, hi_ws = wash_locked[s]
                if lo_ws is not None:
                    w = max(lo_ws, w)
                if hi_ws is not None:
                    w = min(hi_ws, w)
            if max_adv_pct is not None and max_adv_pct > 0.0:
                bars = self._history.get(s) or []
                if bars:
                    tail = bars[-20:]
                    adv_usd = sum(float(b.get("close", 0.0)) * float(b.get("volume", 0.0)) for b in tail) / len(tail)
                    if adv_usd > 0.0:
                        adv_cap_w = (adv_usd * float(max_adv_pct)) / eq
                        w = max(-adv_cap_w, min(adv_cap_w, w))
            out[s] = w
        return out

    def _submit(
        self,
        symbol: str,
        quantity: float,
        order_type: str,
        limit_price: float | None = None,
        stop_price: float | None = None,
        trailing_pct: float | None = None,
        take_profit: float | None = None,
        stop_loss: float | None = None,
        time_in_force: str = "gtc",
        post_only: bool = False,
        extended_hours: bool = False,
        tag: str = "",
        venue: str | None = None,
        smart_style: str | None = None,
    ) -> None:
        qty = float(quantity)
        if abs(qty) <= 1e-12:
            return
        req: dict[str, Any] = {
            "symbol": str(symbol).upper(),
            "side": "buy" if qty > 0 else "sell",
            "order_type": order_type,
            "quantity": abs(qty),
            "limit_price": limit_price,
            "stop_price": stop_price,
            "trailing_pct": trailing_pct,
            "take_profit": take_profit,
            "stop_loss": stop_loss,
            "time_in_force": time_in_force,
            "post_only": bool(post_only),
            "extended_hours": bool(extended_hours),
            "tag": str(tag),
        }
        if venue is not None and str(venue).strip():
            req["venue"] = str(venue).strip()
        if smart_style is not None and str(smart_style).strip():
            req["smart_routing_style"] = str(smart_style).strip()
        self._actions.append(
            {
                "action": "submit_order",
                "request": req,
            }
        )

    def market_order(
        self, symbol: str, quantity: float, tag: str = "", venue: str | None = None
    ) -> None:
        self._submit(symbol, quantity, "market", tag=tag, venue=venue)

    def market_on_open(self, symbol: str, quantity: float, tag: str = "moo") -> None:
        self._submit(symbol, quantity, "market", time_in_force="opg", tag=tag)

    def market_on_close(self, symbol: str, quantity: float, tag: str = "moc") -> None:
        self._submit(symbol, quantity, "market", time_in_force="cls", tag=tag)

    def limit_on_open(
        self, symbol: str, quantity: float, limit_price: float, tag: str = "loo"
    ) -> None:
        self._submit(
            symbol,
            quantity,
            "limit",
            limit_price=float(limit_price),
            time_in_force="opg",
            tag=tag,
        )

    def limit_on_close(
        self, symbol: str, quantity: float, limit_price: float, tag: str = "loc"
    ) -> None:
        self._submit(
            symbol,
            quantity,
            "limit",
            limit_price=float(limit_price),
            time_in_force="cls",
            tag=tag,
        )

    def limit_order(
        self,
        symbol: str,
        quantity: float,
        limit_price: float,
        tag: str = "",
        extended_hours: bool = False,
        venue: str | None = None,
        smart_style: str | None = None,
    ) -> None:
        self._submit(
            symbol,
            quantity,
            "limit",
            limit_price=float(limit_price),
            extended_hours=extended_hours,
            tag=tag,
            venue=venue,
            smart_style=smart_style,
        )

    def smart_maker_order(
        self,
        symbol: str,
        quantity: float,
        limit_price: float | None = None,
        tag: str = "smart-maker",
    ) -> None:
        self._submit(
            symbol,
            quantity,
            "limit",
            limit_price=float(limit_price) if limit_price is not None else None,
            post_only=True,
            tag=tag,
            venue="SMART",
            smart_style="passive_maker_first",
        )

    def post_only_limit(
        self,
        symbol: str,
        quantity: float,
        limit_price: float,
        tag: str = "post-only",
        venue: str | None = None,
    ) -> None:
        self._submit(
            symbol,
            quantity,
            "limit",
            limit_price=float(limit_price),
            post_only=True,
            tag=tag,
            venue=venue,
        )

    def ioc_limit(
        self,
        symbol: str,
        quantity: float,
        limit_price: float,
        tag: str = "ioc",
        venue: str | None = None,
    ) -> None:
        self._submit(
            symbol,
            quantity,
            "limit",
            limit_price=float(limit_price),
            time_in_force="ioc",
            tag=tag,
            venue=venue,
        )

    def fok_limit(
        self,
        symbol: str,
        quantity: float,
        limit_price: float,
        tag: str = "fok",
        venue: str | None = None,
    ) -> None:
        self._submit(
            symbol,
            quantity,
            "limit",
            limit_price=float(limit_price),
            time_in_force="fok",
            tag=tag,
            venue=venue,
        )

    def quote_two_sided(
        self,
        symbol: str,
        bid_price: float | None,
        bid_size: float,
        ask_price: float | None,
        ask_size: float,
        price_tolerance_bps: float = 0.25,
        tag: str = "hft-mm",
    ) -> None:
        self._actions.append(
            {
                "action": "quote_two_sided",
                "symbol": str(symbol).upper(),
                "bid_price": float(bid_price) if (bid_price and bid_price > 0 and bid_size > 0) else None,
                "bid_size": max(0.0, float(bid_size)),
                "ask_price": float(ask_price) if (ask_price and ask_price > 0 and ask_size > 0) else None,
                "ask_size": max(0.0, float(ask_size)),
                "price_tolerance_bps": max(0.0, float(price_tolerance_bps)),
                "tag": str(tag),
            }
        )

    def twap_order(
        self,
        symbol: str,
        quantity: float,
        duration_secs: int = 60,
        slice_count: int = 6,
        jitter_pct: float = 0.10,
        urgency: str = "midpoint_or_touch_peg",
        limit_price: float | None = None,
        seed: int | None = None,
        tag: str = "py-twap",
    ) -> None:
        if abs(quantity) <= 1e-12:
            return
        self._actions.append(
            {
                "action": "submit_algo_order",
                "spec": {
                    "symbol": str(symbol).upper(),
                    "side": "buy" if quantity > 0 else "sell",
                    "total_quantity": abs(float(quantity)),
                    "limit_price": float(limit_price) if limit_price is not None else None,
                    "seed": int(seed) if seed is not None else None,
                    "tag": str(tag),
                    "params": {
                        "algo": "twap",
                        "duration_secs": max(0, int(duration_secs)),
                        "slice_count": max(1, min(500, int(slice_count))),
                        "jitter_pct": max(0.0, min(0.35, float(jitter_pct))),
                        "urgency": str(urgency),
                    },
                },
            }
        )

    def vwap_order(
        self,
        symbol: str,
        quantity: float,
        duration_secs: int = 300,
        bucket_count: int = 10,
        profile: str = "historical_intraday_curve",
        microstructure_tilt: bool = True,
        max_lag_pct: float = 0.20,
        limit_price: float | None = None,
        seed: int | None = None,
        tag: str = "py-vwap",
    ) -> None:
        if abs(quantity) <= 1e-12:
            return
        self._actions.append(
            {
                "action": "submit_algo_order",
                "spec": {
                    "symbol": str(symbol).upper(),
                    "side": "buy" if quantity > 0 else "sell",
                    "total_quantity": abs(float(quantity)),
                    "limit_price": float(limit_price) if limit_price is not None else None,
                    "seed": int(seed) if seed is not None else None,
                    "tag": str(tag),
                    "params": {
                        "algo": "vwap",
                        "duration_secs": max(0, int(duration_secs)),
                        "bucket_count": max(1, min(500, int(bucket_count))),
                        "profile": str(profile),
                        "microstructure_tilt": bool(microstructure_tilt),
                        "max_lag_pct": max(0.0, float(max_lag_pct)),
                    },
                },
            }
        )

    def pov_order(
        self,
        symbol: str,
        quantity: float,
        participation_rate: float = 0.10,
        min_child_qty: float = 0.0,
        max_child_qty: float = 0.0,
        limit_price: float | None = None,
        tag: str = "py-pov",
    ) -> None:
        if abs(quantity) <= 1e-12:
            return
        self._actions.append(
            {
                "action": "submit_algo_order",
                "spec": {
                    "symbol": str(symbol).upper(),
                    "side": "buy" if quantity > 0 else "sell",
                    "total_quantity": abs(float(quantity)),
                    "limit_price": float(limit_price) if limit_price is not None else None,
                    "tag": str(tag),
                    "params": {
                        "algo": "pov",
                        "participation_rate": max(0.001, min(0.50, float(participation_rate))),
                        "min_child_qty": max(0.0, float(min_child_qty)),
                        "max_child_qty": max(0.0, float(max_child_qty)),
                    },
                },
            }
        )

    def iceberg_order(
        self,
        symbol: str,
        quantity: float,
        display_qty: float,
        limit_price: float | None = None,
        display_variance_pct: float = 0.10,
        post_only: bool = True,
        replenish_delay_ms: int = 0,
        prefer_venue_native: bool = False,
        tag: str = "py-iceberg",
    ) -> None:
        if abs(quantity) <= 1e-12:
            return
        self._actions.append(
            {
                "action": "submit_algo_order",
                "spec": {
                    "symbol": str(symbol).upper(),
                    "side": "buy" if quantity > 0 else "sell",
                    "total_quantity": abs(float(quantity)),
                    "limit_price": float(limit_price) if limit_price is not None else None,
                    "tag": str(tag),
                    "params": {
                        "algo": "iceberg",
                        "display_qty": max(0.0, float(display_qty)),
                        "display_variance_pct": max(0.0, min(0.25, float(display_variance_pct))),
                        "post_only": bool(post_only),
                        "replenish_delay_ms": max(0, int(replenish_delay_ms)),
                        "prefer_venue_native": bool(prefer_venue_native),
                    },
                },
            }
        )

    def is_order(
        self,
        symbol: str,
        quantity: float,
        duration_secs: int = 120,
        slice_count: int = 8,
        risk_aversion: float = 1.0,
        temp_impact_bps: float = 5.0,
        perm_impact_bps: float = 0.0,
        volatility_ann: float | None = None,
        adaptive_recompute: bool = True,
        limit_price: float | None = None,
        venue: str | None = None,
        seed: int | None = None,
        tag: str = "py-is",
    ) -> None:
        if abs(quantity) <= 1e-12:
            return
        spec: dict[str, Any] = {
            "symbol": str(symbol).upper(),
            "side": "buy" if quantity > 0 else "sell",
            "total_quantity": abs(float(quantity)),
            "limit_price": float(limit_price) if limit_price is not None else None,
            "seed": int(seed) if seed is not None else None,
            "tag": str(tag),
            "params": {
                "algo": "implementation_shortfall",
                "duration_secs": max(0, int(duration_secs)),
                "slice_count": max(1, min(500, int(slice_count))),
                "risk_aversion": max(0.0, float(risk_aversion)),
                "temp_impact_bps": max(0.01, float(temp_impact_bps)),
                "perm_impact_bps": max(0.0, float(perm_impact_bps)),
                "volatility_ann": (
                    float(volatility_ann)
                    if (volatility_ann is not None and float(volatility_ann) > 0)
                    else None
                ),
                "adaptive_recompute": bool(adaptive_recompute),
            },
        }
        if venue is not None and str(venue).strip():
            spec["venue"] = str(venue).strip()
        self._actions.append({"action": "submit_algo_order", "spec": spec})

    def cancel_algo(self, parent_id: str) -> None:
        self._actions.append({"action": "cancel_algo_order", "parent_id": str(parent_id)})

    def set_option_filter(
        self,
        dte_range: tuple[float, float] | None = None,
        abs_delta_range: tuple[float, float] | None = None,
        max_strikes_around_atm: int | None = None,
        min_open_interest: float | None = None,
        rights: list[str] | None = None,
    ) -> None:
        self._actions.append(
            {
                "action": "set_option_filter",
                "filter": {
                    "dte_range": list(dte_range) if dte_range is not None else None,
                    "abs_delta_range": list(abs_delta_range) if abs_delta_range is not None else None,
                    "max_strikes_around_atm": int(max_strikes_around_atm) if max_strikes_around_atm is not None else None,
                    "min_open_interest": float(min_open_interest) if min_open_interest is not None else None,
                    "rights": list(rights) if rights is not None else None,
                },
            }
        )

    def sabr_iv(
        self,
        forward: float,
        strike: float,
        t_years: float,
        alpha: float,
        beta: float = 0.5,
        rho: float = -0.2,
        nu: float = 0.5,
    ) -> float:
        f = float(forward)
        k = float(strike)
        t = max(0.0, float(t_years))
        a = float(alpha)
        if f <= 0.0 or k <= 0.0 or a <= 0.0:
            return 1e-4
        b = min(1.0, max(0.0, float(beta)))
        omb = 1.0 - b
        r = min(0.999, max(-0.999, float(rho)))
        v = max(0.0, float(nu))
        fk_pow = max(1e-12, (f * k) ** (0.5 * omb))
        log_fk = math.log(f / k)
        c1 = (omb * omb / 24.0) * (a * a) / (fk_pow * fk_pow)
        c2 = 0.25 * (r * b * v * a) / fk_pow
        c3 = ((2.0 - 3.0 * r * r) / 24.0) * (v * v)
        t_mult = max(1e-6, 1.0 + (c1 + c2 + c3) * t)
        if abs(log_fk) < 1e-7:
            return min(12.0, max(1e-4, (a / max(1e-12, f**omb)) * t_mult))
        l2 = log_fk * log_fk
        denom = max(1e-12, 1.0 + (omb * omb / 24.0) * l2 + ((omb**4) / 1920.0) * l2 * l2)
        z = (v / a) * fk_pow * log_fk
        if abs(z) < 1e-7:
            z_chi = 1.0 - 0.5 * r * z + ((3.0 * r * r - 1.0) / 6.0) * z * z
        else:
            disc = math.sqrt(max(1e-16, 1.0 - 2.0 * r * z + z * z))
            num = disc + z - r
            den = max(1e-12, 1.0 - r)
            chi = math.log(num / den) if num > 1e-15 else 0.0
            z_chi = (z / chi) if abs(chi) > 1e-12 else 1.0
        return min(12.0, max(1e-4, (a / (fk_pow * denom)) * z_chi * t_mult))

    def calibrate_vol_surface(self, chain: dict[str, Any]) -> list[dict[str, float]]:
        """Calibrates arbitrage-free eSSVI total-variance slices across maturities from an option chain."""
        spot = float(chain.get("underlying_price") or 0.0)
        ts_ns = int(chain.get("ts_ns") or 0)
        if spot <= 0.0:
            return []
        by_exp: dict[int, tuple[float, list[tuple[float, float]]]] = {}
        for c in chain.get("contracts") or []:
            ymd = int(c.get("expiry_ymd") or 0)
            exp_ts = int(c.get("expiry_ts_ns") or 0)
            strike = float(c.get("strike") or 0.0)
            iv = float(c.get("mark_iv") or 0.0)
            dte = (exp_ts - ts_ns) / 86_400_000_000_000.0
            if ymd > 0 and dte > 1e-3 and strike > 0.0 and iv > 1e-4:
                t_yr = max(1e-5, dte / 365.0)
                if ymd not in by_exp:
                    by_exp[ymd] = (t_yr, [])
                by_exp[ymd][1].append((math.log(strike / spot), iv * iv * t_yr))
        pillars = sorted([(ymd, t, pts) for ymd, (t, pts) in by_exp.items() if len(pts) >= 3], key=lambda x: x[1])
        out: list[dict[str, float]] = []
        prev_th = 0.0
        prev_ps = 0.0
        prev_p = 0.0
        for idx, (ymd, t_yr, pts) in enumerate(pillars):
            atm_w = max(1e-6, min(pts, key=lambda kv: abs(kv[0]))[1])
            if idx == 0:
                th = atm_w
                ps = min(1.8, max(1e-4, 0.5 * math.sqrt(th)))
                pc = -0.20 * ps
            else:
                th = max(atm_w, prev_th + 1e-6)
                ps = prev_ps
                pc = prev_p
            prev_th, prev_ps, prev_p = th, ps, pc
            out.append(
                {
                    "expiry_ymd": float(ymd),
                    "t_years": t_yr,
                    "theta": th,
                    "psi": ps,
                    "rho": max(-0.99, min(0.99, pc / max(1e-8, ps))),
                }
            )
        return out

    def submit_combo(
        self,
        underlying: str,
        legs: list[dict[str, Any]],
        quantity: float = 1.0,
        kind: str = "custom",
        net_limit_price: float | None = None,
        tag: str = "",
        combo_id: str | None = None,
    ) -> None:
        norm_legs = []
        for leg in legs:
            norm_legs.append(
                {
                    "symbol": str(leg["symbol"]).upper(),
                    "side": str(leg.get("side", "buy")).lower(),
                    "ratio": max(1, int(leg.get("ratio", 1))),
                    "con_id": int(leg["con_id"]) if leg.get("con_id") else None,
                }
            )
        self._actions.append(
            {
                "action": "submit_combo",
                "combo": {
                    "combo_id": combo_id,
                    "kind": str(kind).lower(),
                    "underlying": str(underlying).upper(),
                    "quantity": abs(float(quantity)),
                    "legs": norm_legs,
                    "net_limit_price": float(net_limit_price) if net_limit_price is not None else None,
                    "tag": str(tag),
                },
            }
        )

    def iron_condor(
        self,
        underlying: str,
        long_put: str,
        short_put: str,
        short_call: str,
        long_call: str,
        quantity: float = 1.0,
        min_credit: float | None = None,
        tag: str = "",
    ) -> None:
        net_lim = -abs(float(min_credit)) if (min_credit is not None and float(min_credit) > 0.0) else None
        self.submit_combo(
            underlying=underlying,
            kind="iron_condor",
            quantity=quantity,
            net_limit_price=net_lim,
            tag=tag,
            legs=[
                {"symbol": long_put, "side": "buy", "ratio": 1},
                {"symbol": short_put, "side": "sell", "ratio": 1},
                {"symbol": short_call, "side": "sell", "ratio": 1},
                {"symbol": long_call, "side": "buy", "ratio": 1},
            ],
        )

    def vertical_spread(
        self,
        underlying: str,
        buy_symbol: str,
        sell_symbol: str,
        quantity: float = 1.0,
        net_limit_price: float | None = None,
        tag: str = "",
    ) -> None:
        self.submit_combo(
            underlying=underlying,
            kind="vertical",
            quantity=quantity,
            net_limit_price=net_limit_price,
            tag=tag,
            legs=[
                {"symbol": buy_symbol, "side": "buy", "ratio": 1},
                {"symbol": sell_symbol, "side": "sell", "ratio": 1},
            ],
        )

    def modify_order(
        self,
        order_id: str,
        quantity: float | None = None,
        limit_price: float | None = None,
        stop_price: float | None = None,
    ) -> None:
        self._actions.append(
            {
                "action": "update_order",
                "order_id": str(order_id),
                "quantity": float(quantity) if quantity is not None else None,
                "limit_price": float(limit_price) if limit_price is not None else None,
                "stop_price": float(stop_price) if stop_price is not None else None,
            }
        )

    def amend_order(
        self,
        order_id: str,
        new_limit_price: float | None = None,
        new_quantity: float | None = None,
    ) -> None:
        self._actions.append(
            {
                "action": "amend_order",
                "order_id": str(order_id),
                "new_limit_price": float(new_limit_price) if new_limit_price is not None else None,
                "new_quantity": float(new_quantity) if new_quantity is not None else None,
            }
        )

    def stop_order(self, symbol: str, quantity: float, stop_price: float, tag: str = "") -> None:
        self._submit(symbol, quantity, "stop", stop_price=float(stop_price), tag=tag)

    def stop_limit_order(
        self, symbol: str, quantity: float, stop_price: float, limit_price: float, tag: str = ""
    ) -> None:
        self._submit(
            symbol,
            quantity,
            "stop_limit",
            limit_price=float(limit_price),
            stop_price=float(stop_price),
            tag=tag,
        )

    def trailing_stop_order(
        self, symbol: str, quantity: float, trailing_pct: float, tag: str = "trailing"
    ) -> None:
        self._submit(
            symbol,
            quantity,
            "trailing_stop",
            trailing_pct=abs(float(trailing_pct)),
            tag=tag,
        )

    def bracket_order(
        self,
        symbol: str,
        quantity: float,
        take_profit: float,
        stop_loss: float,
        tag: str = "bracket",
    ) -> None:
        self._submit(
            symbol,
            quantity,
            "market",
            take_profit=float(take_profit),
            stop_loss=float(stop_loss),
            tag=tag,
        )

    def cancel_order(self, order_id: str) -> None:
        self._actions.append({"action": "cancel_order", "order_id": str(order_id)})

    def liquidate(self, symbol: str | None = None, tag: str = "") -> None:
        self._actions.append(
            {
                "action": "liquidate",
                "symbol": str(symbol).upper() if symbol else None,
                "tag": str(tag),
            }
        )

    def cancel_all(self, symbol: str | None = None) -> None:
        self._actions.append(
            {
                "action": "cancel_all",
                "symbol": str(symbol).upper() if symbol else None,
            }
        )

    def log(self, message: str, level: str = "INFO") -> None:
        self._actions.append({"action": "log", "level": str(level), "message": str(message)})

    def debug(self, message: str) -> None:
        self.log(message, "DEBUG")

    def plot(self, chart: str, series: str, value: float) -> None:
        v = float(value)
        if v != v:
            return
        self._actions.append(
            {"action": "plot", "chart": str(chart), "series": str(series), "value": v}
        )

    def last_price(self, symbol: str) -> float:
        return float(self._last_prices.get(str(symbol).upper(), 0.0))

    def microstructure(self, symbol: str) -> MicrostructureView:
        key = str(symbol).upper()
        return MicrostructureView(self._microstructure.get(key) or {"symbol": key})


def _install_sdk_modules() -> None:
    sdk = types.ModuleType("quantlab")
    sdk.QCAlgorithm = QCAlgorithm
    sdk.Resolution = Resolution
    sdk.BarData = BarData
    sdk.TickData = TickData
    sdk.SliceData = SliceData
    sdk.MicrostructureView = MicrostructureView
    sys.modules["quantlab"] = sdk
    sys.modules["AlgorithmImports"] = sdk


def _load_strategy_instance(project_dir: str, entry_file: str) -> QCAlgorithm:
    sys.path.insert(0, project_dir)
    entry_path = os.path.join(project_dir, entry_file)
    spec = importlib.util.spec_from_file_location("user_strategy_module", entry_path)
    if spec is None or spec.loader is None:
        raise RuntimeError(f"Could not load strategy module: {entry_path}")
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)

    candidates = [
        obj
        for _, obj in inspect.getmembers(module, inspect.isclass)
        if issubclass(obj, QCAlgorithm) and obj is not QCAlgorithm
    ]
    if not candidates:
        raise RuntimeError(
            f"No QCAlgorithm subclass found in {entry_file}. Define `class MyStrategy(QCAlgorithm): ...`"
        )
    return candidates[0]()


class _AlgoStdoutRedirector:
    """Captures user `print()` calls and redirects them to `algo.log(...)` instead of corrupting NDJSON."""

    def __init__(self) -> None:
        self._algo: QCAlgorithm | None = None
        self._buf: str = ""

    def attach(self, algo: QCAlgorithm | None) -> None:
        self._algo = algo

    def write(self, text: str) -> int:
        if not text:
            return 0
        self._buf += text
        while "\n" in self._buf:
            line, self._buf = self._buf.split("\n", 1)
            self._emit(line)
        return len(text)

    def flush(self) -> None:
        if self._buf:
            self._emit(self._buf)
            self._buf = ""

    def _emit(self, line: str) -> None:
        cleaned = line.rstrip("\r")
        if not cleaned:
            return
        if self._algo is not None:
            self._algo.log(cleaned, level="INFO")
        else:
            sys.stderr.write(cleaned + "\n")
            sys.stderr.flush()


import mmap
import struct

try:
    import msgpack as _native_msgpack  # type: ignore[import-untyped]
except Exception:
    _native_msgpack = None


def _mp_pack_into(obj: Any, out: bytearray) -> None:
    if obj is None:
        out.append(0xC0)
    elif obj is False:
        out.append(0xC2)
    elif obj is True:
        out.append(0xC3)
    elif isinstance(obj, int):
        if 0 <= obj <= 0x7F:
            out.append(obj)
        elif -32 <= obj < 0:
            out.append(obj & 0xFF)
        elif 0 <= obj <= 0xFF:
            out.append(0xCC)
            out.append(obj)
        elif 0 <= obj <= 0xFFFF:
            out.extend(struct.pack(">BH", 0xCD, obj))
        elif 0 <= obj <= 0xFFFFFFFF:
            out.extend(struct.pack(">BI", 0xCE, obj))
        elif 0 <= obj <= 0xFFFFFFFFFFFFFFFF:
            out.extend(struct.pack(">BQ", 0xCF, obj))
        elif -128 <= obj < 0:
            out.extend(struct.pack(">Bb", 0xD0, obj))
        elif -32768 <= obj < 0:
            out.extend(struct.pack(">Bh", 0xD1, obj))
        elif -2147483648 <= obj < 0:
            out.extend(struct.pack(">Bi", 0xD2, obj))
        else:
            out.extend(struct.pack(">Bq", 0xD3, obj))
    elif isinstance(obj, float):
        out.extend(struct.pack(">Bd", 0xCB, obj))
    elif isinstance(obj, str):
        b = obj.encode("utf-8")
        n = len(b)
        if n <= 31:
            out.append(0xA0 | n)
        elif n <= 0xFF:
            out.extend(struct.pack(">BB", 0xD9, n))
        elif n <= 0xFFFF:
            out.extend(struct.pack(">BH", 0xDA, n))
        else:
            out.extend(struct.pack(">BI", 0xDB, n))
        out.extend(b)
    elif isinstance(obj, (bytes, bytearray)):
        n = len(obj)
        if n <= 0xFF:
            out.extend(struct.pack(">BB", 0xC4, n))
        elif n <= 0xFFFF:
            out.extend(struct.pack(">BH", 0xC5, n))
        else:
            out.extend(struct.pack(">BI", 0xC6, n))
        out.extend(obj)
    elif isinstance(obj, (list, tuple)):
        n = len(obj)
        if n <= 15:
            out.append(0x90 | n)
        elif n <= 0xFFFF:
            out.extend(struct.pack(">BH", 0xDC, n))
        else:
            out.extend(struct.pack(">BI", 0xDD, n))
        for item in obj:
            _mp_pack_into(item, out)
    elif isinstance(obj, dict):
        n = len(obj)
        if n <= 15:
            out.append(0x80 | n)
        elif n <= 0xFFFF:
            out.extend(struct.pack(">BH", 0xDE, n))
        else:
            out.extend(struct.pack(">BI", 0xDF, n))
        for k, v in obj.items():
            _mp_pack_into(str(k), out)
            _mp_pack_into(v, out)
    else:
        _mp_pack_into(str(obj), out)


def _mp_pack(obj: Any) -> bytes:
    if _native_msgpack is not None:
        return _native_msgpack.packb(obj, use_bin_type=True)
    buf = bytearray()
    _mp_pack_into(obj, buf)
    return bytes(buf)


def _mp_unpack_at(buf: bytes, off: int) -> tuple[Any, int]:
    tag = buf[off]
    off += 1
    if tag <= 0x7F:
        return tag, off
    if tag >= 0xE0:
        return tag - 256, off
    if 0x80 <= tag <= 0x8F:
        n = tag & 0x0F
        d: dict[str, Any] = {}
        for _ in range(n):
            k, off = _mp_unpack_at(buf, off)
            v, off = _mp_unpack_at(buf, off)
            d[str(k)] = v
        return d, off
    if 0x90 <= tag <= 0x9F:
        n = tag & 0x0F
        arr: list[Any] = []
        for _ in range(n):
            item, off = _mp_unpack_at(buf, off)
            arr.append(item)
        return arr, off
    if 0xA0 <= tag <= 0xBF:
        n = tag & 0x1F
        return buf[off : off + n].decode("utf-8"), off + n
    if tag == 0xC0:
        return None, off
    if tag == 0xC2:
        return False, off
    if tag == 0xC3:
        return True, off
    if tag == 0xCA:
        return struct.unpack_from(">f", buf, off)[0], off + 4
    if tag == 0xCB:
        return struct.unpack_from(">d", buf, off)[0], off + 8
    if tag == 0xCC:
        return buf[off], off + 1
    if tag == 0xCD:
        return struct.unpack_from(">H", buf, off)[0], off + 2
    if tag == 0xCE:
        return struct.unpack_from(">I", buf, off)[0], off + 4
    if tag == 0xCF:
        return struct.unpack_from(">Q", buf, off)[0], off + 8
    if tag == 0xD0:
        return struct.unpack_from(">b", buf, off)[0], off + 1
    if tag == 0xD1:
        return struct.unpack_from(">h", buf, off)[0], off + 2
    if tag == 0xD2:
        return struct.unpack_from(">i", buf, off)[0], off + 4
    if tag == 0xD3:
        return struct.unpack_from(">q", buf, off)[0], off + 8
    if tag in (0xD9, 0xC4):
        n = buf[off]
        off += 1
        return buf[off : off + n].decode("utf-8", errors="replace"), off + n
    if tag in (0xDA, 0xC5):
        n = struct.unpack_from(">H", buf, off)[0]
        off += 2
        return buf[off : off + n].decode("utf-8", errors="replace"), off + n
    if tag in (0xDB, 0xC6):
        n = struct.unpack_from(">I", buf, off)[0]
        off += 4
        return buf[off : off + n].decode("utf-8", errors="replace"), off + n
    if tag == 0xDC:
        n = struct.unpack_from(">H", buf, off)[0]
        off += 2
        arr = []
        for _ in range(n):
            item, off = _mp_unpack_at(buf, off)
            arr.append(item)
        return arr, off
    if tag == 0xDD:
        n = struct.unpack_from(">I", buf, off)[0]
        off += 4
        arr = []
        for _ in range(n):
            item, off = _mp_unpack_at(buf, off)
            arr.append(item)
        return arr, off
    if tag == 0xDE:
        n = struct.unpack_from(">H", buf, off)[0]
        off += 2
        d = {}
        for _ in range(n):
            k, off = _mp_unpack_at(buf, off)
            v, off = _mp_unpack_at(buf, off)
            d[str(k)] = v
        return d, off
    if tag == 0xDF:
        n = struct.unpack_from(">I", buf, off)[0]
        off += 4
        d = {}
        for _ in range(n):
            k, off = _mp_unpack_at(buf, off)
            v, off = _mp_unpack_at(buf, off)
            d[str(k)] = v
        return d, off
    raise ValueError(f"Unsupported MsgPack tag 0x{tag:02x}")


def _mp_unpack(buf: bytes) -> Any:
    if _native_msgpack is not None:
        return _native_msgpack.unpackb(buf, raw=False, strict_map_key=False)
    val, _ = _mp_unpack_at(buf, 0)
    return val


def _read_exact_fd(fd: int, count: int) -> bytes | None:
    chunks: list[bytes] = []
    rem = count
    while rem > 0:
        piece = os.read(fd, rem)
        if not piece:
            if rem == count:
                return None
            raise EOFError("Unexpected EOF reading binary MsgPack IPC frame")
        chunks.append(piece)
        rem -= len(piece)
    return b"".join(chunks) if len(chunks) > 1 else (chunks[0] if chunks else b"")


def _write_all_fd(fd: int, payload: bytes) -> None:
    mv = memoryview(payload)
    off = 0
    total = len(payload)
    while off < total:
        n = os.write(fd, mv[off:])
        if n <= 0:
            raise BrokenPipeError("Failed writing binary MsgPack IPC frame")
        off += n


def _unpack_qlarw_mmap(path: str) -> list[dict[str, Any]]:
    flags = os.O_RDONLY | getattr(os, "O_BINARY", 0)
    fd = os.open(path, flags)
    try:
        st_size = os.fstat(fd).st_size
        if st_size < 32:
            return []
        mm = mmap.mmap(fd, 0, access=mmap.ACCESS_READ)
        try:
            if mm[0:8] != b"QLARW01\x00":
                raise ValueError("Invalid QLARW01 mmap history magic header")
            _ver, n_rows, n_syms, dict_len, _seq = struct.unpack_from("<IIIIQ", mm, 8)
            if n_rows == 0:
                return []
            syms: list[str] = []
            d_off = 32
            for _ in range(n_syms):
                slen = struct.unpack_from("<H", mm, d_off)[0]
                d_off += 2
                syms.append(mm[d_off : d_off + slen].decode("utf-8").upper())
                d_off += slen
            off = 32 + dict_len
            sym_ids = struct.unpack_from(f"<{n_rows}H", mm, off)
            off += (n_rows * 2 + 7) & ~7
            ts_col = struct.unpack_from(f"<{n_rows}q", mm, off)
            off += n_rows * 8
            op_col = struct.unpack_from(f"<{n_rows}d", mm, off)
            off += n_rows * 8
            hi_col = struct.unpack_from(f"<{n_rows}d", mm, off)
            off += n_rows * 8
            lo_col = struct.unpack_from(f"<{n_rows}d", mm, off)
            off += n_rows * 8
            cl_col = struct.unpack_from(f"<{n_rows}d", mm, off)
            off += n_rows * 8
            vo_col = struct.unpack_from(f"<{n_rows}d", mm, off)
        finally:
            mm.close()
    finally:
        os.close(fd)

    return [
        {
            "symbol": syms[sym_ids[i]],
            "ts_ns": ts_col[i],
            "open": op_col[i],
            "high": hi_col[i],
            "low": lo_col[i],
            "close": cl_col[i],
            "volume": vo_col[i],
        }
        for i in range(n_rows)
    ]


def _append_history_bars(algo: QCAlgorithm, bars: list[dict[str, Any]]) -> None:
    for bar in bars:
        sym = str(bar["symbol"]).upper()
        buf = algo._history.setdefault(sym, [])
        if buf and int(buf[-1]["ts_ns"]) == int(bar["ts_ns"]):
            buf[-1] = bar
        else:
            buf.append(bar)
            if len(buf) > algo._history_cap:
                del buf[: len(buf) - algo._history_cap]


def _sync(algo: QCAlgorithm, msg: dict[str, Any]) -> None:
    algo.ts_ns = int(msg.get("ts_ns", 0))
    algo.is_warming_up = bool(msg.get("is_warming_up", False))
    if "portfolio" in msg and msg["portfolio"] is not None:
        algo.portfolio = PortfolioView(msg["portfolio"])

    # Full or incremental indicator sync
    if "indicators" in msg and msg["indicators"] is not None:
        algo._indicators = msg["indicators"]
    elif "indicators_delta" in msg and msg["indicators_delta"]:
        algo._indicators.update(msg["indicators_delta"])

    # Full or incremental microstructure sync
    if "microstructure" in msg and msg["microstructure"] is not None:
        algo._microstructure = msg["microstructure"]
    elif "microstructure_delta" in msg and msg["microstructure_delta"]:
        algo._microstructure.update(msg["microstructure_delta"])

    # Full or incremental last_prices sync
    if "last_prices" in msg and msg["last_prices"] is not None:
        algo._last_prices = msg["last_prices"]
    elif "last_prices_delta" in msg and msg["last_prices_delta"]:
        algo._last_prices.update(msg["last_prices_delta"])

    # Full or incremental ObjectStore sync
    if "object_store" in msg and msg["object_store"] is not None:
        algo._object_store = dict(msg["object_store"])
    else:
        if "object_store_delta" in msg and msg["object_store_delta"]:
            algo._object_store.update(msg["object_store_delta"])
        if "object_store_removed" in msg and msg["object_store_removed"]:
            for k in msg["object_store_removed"]:
                algo._object_store.pop(k, None)

    # Incremental bar history ring-buffer sync (inline delta OR zero-copy mmap columnar buffer)
    if msg.get("history_reset"):
        algo._history.clear()
    mmap_meta = msg.get("history_mmap")
    if mmap_meta and isinstance(mmap_meta, dict) and mmap_meta.get("path"):
        _append_history_bars(algo, _unpack_qlarw_mmap(str(mmap_meta["path"])))
    if "history_delta" in msg and msg["history_delta"]:
        _append_history_bars(algo, msg["history_delta"])
    if "pit_fundamentals" in msg and msg["pit_fundamentals"] is not None:
        algo._pit_fundamentals = list(msg["pit_fundamentals"])
    if "pit_earnings" in msg and msg["pit_earnings"] is not None:
        algo._pit_earnings = list(msg["pit_earnings"])


def _dispatch_event(
    algo: QCAlgorithm,
    msg: dict[str, Any],
    has_custom_on_bar: bool,
    has_custom_on_tick: bool,
    has_custom_on_data: bool,
) -> list[str] | None:
    op = msg.get("op")
    selected_symbols: list[str] | None = None
    if op == "on_bar":
        _sync(algo, msg)
        bar = BarData(msg["bar"])
        if has_custom_on_bar:
            algo.on_bar(bar)
        elif has_custom_on_data:
            algo.on_data(SliceData(bar=bar))
    elif op == "on_tick":
        _sync(algo, msg)
        tick = TickData(msg["tick"])
        if has_custom_on_tick:
            algo.on_tick(tick)
        elif has_custom_on_data:
            algo.on_data(SliceData(tick=tick))
    elif op == "on_orderbook":
        _sync(algo, msg)
        algo.on_orderbook(msg.get("orderbook") or {})
    elif op == "on_option_chain":
        _sync(algo, msg)
        algo.on_option_chain(msg.get("chain") or {})
    elif op == "on_consolidated_bar":
        _sync(algo, msg)
        algo.on_consolidated_bar(int(msg.get("period_secs", 60)), BarData(msg["bar"]))
    elif op == "on_schedule":
        _sync(algo, msg)
        sname = str(msg.get("name", ""))
        cb = algo._schedule_callbacks.get(sname)
        if callable(cb):
            cb()
        else:
            algo.on_schedule(sname)
    elif op == "on_universe_selection":
        _sync(algo, msg)
        res = algo.on_universe_selection(list(msg.get("candidates") or []))
        if res is not None:
            selected_symbols = [str(s).upper() for s in res if str(s).strip()]
    elif op == "on_securities_changed":
        _sync(algo, msg)
        algo.on_securities_changed(
            list(msg.get("added") or []), list(msg.get("removed") or [])
        )
    elif op == "on_order_event":
        _sync(algo, msg)
        algo.on_order_event(msg.get("order") or {})
    elif op == "on_end":
        _sync(algo, msg)
        algo.on_end_of_algorithm()
    return selected_symbols


def _handle_rpc_message(
    msg: dict[str, Any],
    algo_box: list[QCAlgorithm],
    algo_cls: type[QCAlgorithm],
    stdout_catcher: _AlgoStdoutRedirector,
    has_custom_on_bar: bool,
    has_custom_on_tick: bool,
    has_custom_on_data: bool,
) -> tuple[bool, dict[str, Any]]:
    selected_symbols: list[str] | None = None
    flushed_at: int | None = None
    algo = algo_box[0]
    try:
        op = msg.get("op")
        algo._actions = []
        algo._pending_indicators = []

        if op == "shutdown":
            return True, {"ok": True}

        if op == "reset":
            algo = algo_cls()
            algo_box[0] = algo
            stdout_catcher.attach(algo)
            algo._actions = []
            algo._pending_indicators = []
            algo._parameters = msg.get("parameters") or {}
            algo._object_store = dict(msg.get("object_store") or {})
            algo.initialize()
            if (has_custom_on_bar and has_custom_on_data) or (
                has_custom_on_tick and has_custom_on_data
            ):
                algo.log(
                    "Both specific handler (on_bar/on_tick) and generic on_data() are defined; "
                    "QuantLab dispatches only the specific handler to prevent duplicate execution.",
                    level="INFO",
                )
        elif op == "initialize":
            algo._parameters = msg.get("parameters") or {}
            algo._object_store = dict(msg.get("object_store") or {})
            algo.initialize()
            if (has_custom_on_bar and has_custom_on_data) or (
                has_custom_on_tick and has_custom_on_data
            ):
                algo.log(
                    "Both specific handler (on_bar/on_tick) and generic on_data() are defined; "
                    "QuantLab dispatches only the specific handler to prevent duplicate execution.",
                    level="INFO",
                )
        elif op == "batch_events":
            for idx, sub_msg in enumerate(msg.get("events") or []):
                sel = _dispatch_event(
                    algo,
                    sub_msg,
                    has_custom_on_bar,
                    has_custom_on_tick,
                    has_custom_on_data,
                )
                if sel is not None:
                    selected_symbols = sel
                if (
                    algo._actions
                    or algo._pending_indicators
                    or selected_symbols is not None
                ):
                    flushed_at = idx
                    break
        else:
            selected_symbols = _dispatch_event(
                algo,
                msg,
                has_custom_on_bar,
                has_custom_on_tick,
                has_custom_on_data,
            )

        stdout_catcher.flush()
        resp: dict[str, Any] = {
            "ok": True,
            "actions": algo._actions,
            "indicators": algo._pending_indicators,
        }
        if selected_symbols is not None:
            resp["selected_symbols"] = selected_symbols
        if flushed_at is not None:
            resp["flushed_at"] = flushed_at
    except Exception as exc:
        stdout_catcher.flush()
        resp = {
            "ok": False,
            "error": f"{type(exc).__name__}: {exc}\n{traceback.format_exc()}",
            "actions": [],
            "indicators": [],
        }
    return False, resp


def main() -> None:
    if len(sys.argv) < 3:
        sys.stderr.write("Usage: python_worker.py <project_dir> <entry_file> [--wire-format msgpack|ndjson]\n")
        sys.exit(2)

    wire_format = "ndjson"
    extra = sys.argv[3:]
    for i, tok in enumerate(extra):
        if tok == "--wire-format" and i + 1 < len(extra):
            wire_format = extra[i + 1].strip().lower()
        elif tok.startswith("--wire-format="):
            wire_format = tok.split("=", 1)[1].strip().lower()
    use_msgpack = wire_format in ("msgpack", "msg_pack_binary", "binary")

    # Isolate the RPC channel onto a private duplicated fd before loading any user or
    # third-party code, and redirect fd 1 + sys.stdout so `print()` or C-extension writes
    # can NEVER corrupt the protocol stream!
    proto_fd = os.dup(1)
    os.dup2(2, 1)
    if use_msgpack and os.name == "nt":
        import msvcrt  # type: ignore[import-not-found]
        msvcrt.setmode(0, os.O_BINARY)
        msvcrt.setmode(proto_fd, os.O_BINARY)

    proto_out = None if use_msgpack else os.fdopen(proto_fd, "w", encoding="utf-8", buffering=1)
    stdout_catcher = _AlgoStdoutRedirector()
    sys.stdout = stdout_catcher  # type: ignore[assignment]

    _install_sdk_modules()
    try:
        algo = _load_strategy_instance(sys.argv[1], sys.argv[2])
    except Exception:
        sys.stderr.write(traceback.format_exc())
        sys.stderr.flush()
        sys.exit(1)

    stdout_catcher.attach(algo)
    algo_cls = type(algo)
    has_custom_on_bar = algo_cls.on_bar is not QCAlgorithm.on_bar
    has_custom_on_tick = algo_cls.on_tick is not QCAlgorithm.on_tick
    has_custom_on_data = algo_cls.on_data is not QCAlgorithm.on_data
    algo_box = [algo]

    if use_msgpack:
        while True:
            hdr = _read_exact_fd(0, 4)
            if not hdr:
                break
            frame_len = struct.unpack(">I", hdr)[0]
            body = _read_exact_fd(0, frame_len)
            if body is None:
                break
            try:
                msg = _mp_unpack(body)
            except Exception as exc:
                err_payload = _mp_pack(
                    {
                        "ok": False,
                        "error": f"MsgPack decode error: {exc}",
                        "actions": [],
                        "indicators": [],
                    }
                )
                _write_all_fd(proto_fd, struct.pack(">I", len(err_payload)) + err_payload)
                continue
            should_quit, resp = _handle_rpc_message(
                msg,
                algo_box,
                algo_cls,
                stdout_catcher,
                has_custom_on_bar,
                has_custom_on_tick,
                has_custom_on_data,
            )
            packed = _mp_pack(resp)
            _write_all_fd(proto_fd, struct.pack(">I", len(packed)) + packed)
            if should_quit:
                break
        try:
            os.close(proto_fd)
        except OSError:
            pass
    else:
        assert proto_out is not None
        for line in sys.stdin:
            line = line.strip()
            if not line:
                continue
            try:
                msg = json.loads(line)
            except Exception as exc:
                proto_out.write(
                    json.dumps(
                        {
                            "ok": False,
                            "error": f"JSON decode error: {exc}",
                            "actions": [],
                            "indicators": [],
                        }
                    )
                    + "\n"
                )
                proto_out.flush()
                continue
            should_quit, resp = _handle_rpc_message(
                msg,
                algo_box,
                algo_cls,
                stdout_catcher,
                has_custom_on_bar,
                has_custom_on_tick,
                has_custom_on_data,
            )
            proto_out.write(json.dumps(resp) + "\n")
            proto_out.flush()
            if should_quit:
                break


if __name__ == "__main__":
    main()
