"""BRK-001: behaviour every broker adapter must have, run against each adapter (IBKR through a fake
client)."""

from datetime import UTC, datetime

import pytest

from quantlab.brokers.base import (
    BrokerAdapter,
    BrokerError,
    BrokerOrder,
    BrokerUnavailable,
    OrderAccepted,
    OrderCancelled,
    OrderType,
    Side,
)
from quantlab.brokers.ibkr import IBKRPaperBroker
from quantlab.brokers.ibkr_live import IBKRLiveBroker
from quantlab.brokers.paper import PaperBroker
from quantlab.core.clock import ManualClock
from quantlab.data.market_data import DataState, Quote

from .test_ibkr_broker import FakeIB

T0 = datetime(2026, 11, 9, 15, 0, tzinfo=UTC)
ADAPTERS = ("paper", "ibkr-paper", "ibkr-live")


def quote(symbol):
    return Quote(symbol, DataState.SIMULATED, "t", T0, T0, bid=49.99, ask=50.01, last=50.0)


@pytest.fixture(params=ADAPTERS)
def adapter(request, tmp_path):
    clock = ManualClock(T0)
    if request.param == "paper":
        return PaperBroker(tmp_path / "p.json", quote, starting_cash=10_000.0, now=clock.now)
    if request.param == "ibkr-paper":
        fake = FakeIB(accounts=("DU1",))
        return IBKRPaperBroker(fake, host="h", port=4002, client_id=1, live_port=4001, ack_timeout_s=0.0)
    fake = FakeIB(accounts=("U1",))
    return IBKRLiveBroker(
        fake, host="h", port=4001, client_id=1, paper_port=4002, account="U1", ack_timeout_s=0.0
    )


def limit(order_id="o1", price=1.0):
    return BrokerOrder(order_id, "SPY", Side.BUY, 1.0, OrderType.LIMIT, limit_price=price)


def accepted(adapter):
    return [e for e in adapter.events() if isinstance(e.event, OrderAccepted)]


def test_implements_the_protocol(adapter):
    assert isinstance(adapter, BrokerAdapter)
    assert adapter.mode in ("paper", "live")


def test_working_order_is_reported_open_and_accepted(adapter):
    adapter.submit(limit())
    assert "o1" in adapter.open_order_ids()
    assert [e.event.order_id for e in accepted(adapter)] == ["o1"]


def test_a_duplicate_id_is_refused(adapter):
    adapter.submit(limit())
    with pytest.raises(BrokerError):
        adapter.submit(limit())


def test_cancel_reports_and_clears(adapter):
    adapter.submit(limit())
    adapter.cancel("o1")
    assert "o1" not in adapter.open_order_ids()
    assert any(isinstance(e.event, OrderCancelled) and e.event.order_id == "o1" for e in adapter.events())


def test_cancelling_an_unknown_order_is_refused(adapter):
    with pytest.raises(BrokerError):
        adapter.cancel("nope")


def test_events_repeat_until_acknowledged_by_sequence(adapter):
    adapter.submit(limit())
    first = adapter.events()
    assert first
    assert [e.seq for e in adapter.events()] == [e.seq for e in first]
    adapter.acknowledge(max(e.seq for e in first))
    assert not [e for e in adapter.events() if e.seq <= max(x.seq for x in first)]


def test_snapshot_is_consistent_with_the_single_reads(adapter):
    adapter.submit(limit())
    snap = adapter.snapshot()
    assert set(snap.open_order_ids) == adapter.open_order_ids()
    assert snap.cash == adapter.cash()
    assert list(snap.positions) == adapter.positions()


def test_modify_of_an_unknown_order_is_refused(adapter):
    with pytest.raises(BrokerError):
        adapter.modify(limit("nope", 2.0))


def test_broker_unavailable_is_a_broker_error():
    assert issubclass(BrokerUnavailable, BrokerError)
