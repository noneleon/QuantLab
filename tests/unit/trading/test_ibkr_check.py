"""The paper-login check (KI-0075): what it refuses, what it reports, and that it leaves nothing working.
Fake client only: the check exists to be run against a real gateway by the owner."""

from dataclasses import replace

import pytest

from quantlab.brokers.base import OrderType, Side
from quantlab.brokers.ibkr import IBExecRecord, IBOrderRecord
from quantlab.brokers.ibkr_check import PREFIX, run_paper_checks
from tests.unit.trading.test_ibkr_broker import ACCOUNT, T0, FakeIB


class Gateway:
    """One paper login shared by every client id, like TWS: orders live here, not in a client."""

    def __init__(self, accounts=(ACCOUNT,), cancel_by_others=True, market_open=True):
        self.accounts = list(accounts)
        self.cancel_by_others = cancel_by_others
        self.market_open = market_open
        self.orders: dict[str, IBOrderRecord] = {}
        self.owner: dict[str, int] = {}
        self.execs: list[IBExecRecord] = []
        self.placed: list[tuple[int, object]] = []
        self.clients: list[Client] = []
        self.refuse_second = False
        self.perm = 100

    def client(self):
        made = Client(self)
        self.clients.append(made)
        return made


class Client(FakeIB):
    def __init__(self, gateway):
        super().__init__(gateway.accounts)
        self.gw = gateway
        self.client_id = None

    def connect(self, host, port, client_id, timeout):
        if self.gw.refuse_second and len([c for c in self.gw.clients if c.connected]) >= 1:
            raise ConnectionRefusedError("client id is already in use")
        self.client_id = client_id
        self.connected = True

    def place(self, order, account):
        gw = self.gw
        gw.perm += 1
        gw.placed.append((self.client_id, order))
        gw.owner[order.order_id] = self.client_id
        if order.order_type is OrderType.MARKET:
            if not gw.market_open:
                gw.orders[order.order_id] = IBOrderRecord(order.order_id, gw.perm, "PreSubmitted", account)
                return
            gw.orders[order.order_id] = IBOrderRecord(order.order_id, gw.perm, "Filled", account)
            gw.execs.append(
                IBExecRecord(f"e{len(gw.execs)}", order.order_id, account, order.symbol,
                             "BOT" if order.side is Side.BUY else "SLD", order.quantity, 500.0, 1.0, T0)
            )  # fmt: skip
        else:
            gw.orders[order.order_id] = IBOrderRecord(order.order_id, gw.perm, "Submitted", account)

    def cancel(self, order_ref):
        record = self.gw.orders.get(order_ref)
        if record is None or record.status not in ("Submitted", "PreSubmitted"):
            return False
        if self.gw.owner[order_ref] == self.client_id or self.gw.cancel_by_others:
            self.gw.orders[order_ref] = replace(record, status="Cancelled")
        return True

    def orders(self):
        return list(self.gw.orders.values())

    def open_refs(self):
        return [
            (o.order_ref, o.perm_id)
            for o in self.gw.orders.values()
            if o.status in ("Submitted", "PreSubmitted")
        ]

    def executions(self, account):
        return list(self.gw.execs)

    def positions(self, account):
        return []

    def other_positions(self, account):
        return []

    def cash(self, account):
        return 1_000_000.0

    def wait(self, timeout):
        return None


def run(gw, **options):
    settings = dict(host="127.0.0.1", port=7497, live_port=4001, client_id=17, second_client_id=20,
                    expected_account=None, wait_s=1.0, run_id="t")  # fmt: skip
    checks = run_paper_checks(gw.client, **(settings | options))
    return {c.name: c for c in checks}, checks


def working(gw):
    return [o.order_ref for o in gw.orders.values() if o.status in ("Submitted", "PreSubmitted")]


def test_total_cash_reads_what_a_real_paper_login_reports():
    """Rows as TWS 10.39 sent them: TotalCashValue has the base currency's name, not BASE."""
    from quantlab.brokers.ib_async_trading import total_cash

    real = [
        ("AccruedCash", "BASE", "0.00"), ("CashBalance", "USD", "12.50"),
        ("TotalCashBalance", "USD", "12.50"),
        ("TotalCashBalance", "BASE", "1012.50"), ("TotalCashValue", "USD", "1000.00"),
    ]  # fmt: skip
    assert total_cash(real) == 1012.50
    assert total_cash([("TotalCashValue", "USD", "1000.00")]) == 1000.00  # no per-currency rows
    assert total_cash([("TotalCashValue-S", "USD", "5"), ("NetLiquidation", "USD", "9")]) is None
    assert total_cash([("TotalCashBalance", "BASE", "nan"), ("TotalCashValue", "USD", "7")]) == 7.0
    assert total_cash([("TotalCashBalance", "BASE", "")]) is None
    assert total_cash([("TotalCashBalance", "BASE", "0.00")]) == 0.0  # an empty account is not "unknown"


@pytest.mark.parametrize("port", [4001, 7496, 5000])
def test_a_live_port_is_refused_before_anything_connects(port):
    gw = Gateway()
    by_name, checks = run(
        gw, port=port, live_port=5000 if port == 5000 else 4001, place_orders=True, fill=True
    )
    assert [c.status for c in checks] == ["fail"] and "live port" in by_name["paper port"].detail
    assert gw.clients == []


@pytest.mark.parametrize("accounts", [["U1234567"], ["DU111", "U222"], []])
def test_a_login_that_is_not_all_paper_accounts_is_refused_and_disconnected(accounts):
    gw = Gateway(accounts)
    _, checks = run(gw, place_orders=True, fill=True)
    assert checks[-1].name == "paper accounts only" and checks[-1].status == "fail"
    assert gw.placed == [] and not gw.clients[0].connected


def test_the_expected_account_must_be_in_the_login():
    by_name, _ = run(Gateway(), expected_account="DU999")
    assert (
        by_name["paper accounts only"].status == "fail" and "DU999" in by_name["paper accounts only"].detail
    )


def test_a_gateway_that_is_not_running_is_explained():
    gw = Gateway()
    made = gw.client

    def refusing():
        client = made()
        client.connect = lambda *a: (_ for _ in ()).throw(ConnectionRefusedError("refused"))
        return client

    checks = run_paper_checks(refusing, host="127.0.0.1", port=7497, live_port=4001, client_id=17,
                              second_client_id=20, expected_account=None)  # fmt: skip
    assert checks[-1].status == "fail" and "Enable ActiveX and Socket Clients" in checks[-1].detail


def test_an_order_the_gateway_never_acknowledges_is_a_failure_and_is_cancelled():
    """Seen on a real TWS (CHANGE-0070): the order stayed ApiPending with permId 0."""
    gw = Gateway()

    class Unacknowledged(Client):
        def place(self, order, account):
            gw.placed.append((self.client_id, order))
            gw.owner[order.order_id] = self.client_id
            gw.orders[order.order_id] = IBOrderRecord(
                order.order_id, 0, "ApiPending", account, reason="321: read-only"
            )

        def cancel(self, order_ref):
            gw.orders[order_ref] = replace(gw.orders[order_ref], status="ApiCancelled")
            return True

    def make():
        client = Unacknowledged(gw)
        gw.clients.append(client)
        return client

    checks = run_paper_checks(
        make, host="127.0.0.1", port=7497, live_port=4001, client_id=17, second_client_id=20,
        expected_account=None, place_orders=True, fill=True, wait_s=1.0,
    )  # fmt: skip
    by_name = {c.name: c for c in checks}
    last = by_name["place a resting order"]
    assert last.status == "fail" and checks[-1].name == "no check order left working"
    assert checks[-1].status == "ok"  # cancelled, and verified at the broker
    assert (
        "did not take the order" in last.detail
        and "321: read-only" in last.detail
        and "Read-Only API" in last.detail
    )
    assert len(gw.placed) == 1 and [o.status for o in gw.orders.values()] == ["ApiCancelled"]


def test_check_orders_left_by_an_earlier_run_are_cancelled_first():
    """Seen on a real TWS: a check order cancelled while unacknowledged went live afterwards."""
    gw = Gateway()
    gw.orders["qlcheck-old-rest"] = IBOrderRecord("qlcheck-old-rest", 5, "Submitted", ACCOUNT)
    gw.owner["qlcheck-old-rest"] = 17
    gw.orders["manual"] = IBOrderRecord("", 6, "Submitted", ACCOUNT)  # placed by hand: never touched
    gw.owner["manual"] = 0
    by_name, _ = run(gw)
    assert by_name["check orders left by an earlier run"].status == "ok"
    assert gw.orders["qlcheck-old-rest"].status == "Cancelled" and gw.orders["manual"].status == "Submitted"
    assert gw.placed == [] and "no check order left working" not in by_name  # nothing placed this time


def test_an_order_that_will_not_go_away_is_reported_loudly():
    gw = Gateway()
    stuck = Client(gw)
    stuck.cancel = lambda ref: True  # the request is sent, the broker ignores it
    gw.clients.append(stuck)
    checks = run_paper_checks(
        lambda: stuck, host="127.0.0.1", port=7497, live_port=4001, client_id=17, second_client_id=20,
        expected_account=None, place_orders=True, wait_s=1.0,
    )  # fmt: skip
    last = checks[-1]
    assert (
        last.name == "no check order left working"
        and last.status == "fail"
        and "cancel in TWS" in last.detail
    )


def test_the_default_run_reads_and_places_nothing():
    gw = Gateway()
    by_name, checks = run(gw)
    assert gw.placed == [] and by_name["orders"].status == "skipped"
    assert by_name["cash"].status == "ok" and by_name["connect"].status == "ok"
    assert not any(c.status == "fail" for c in checks) and all(not c.connected for c in gw.clients)


def test_orders_run_places_one_resting_share_and_answers_the_second_client_questions():
    gw = Gateway()
    by_name, _ = run(gw, place_orders=True)
    ((client_id, order),) = gw.placed
    assert client_id == 17 and order.order_id == f"{PREFIX}t-rest" and order.quantity == 1.0
    assert (order.side, order.order_type, order.limit_price) == (Side.BUY, OrderType.LIMIT, 1.0)
    for name in ("place a resting order", "fresh open orders show it", "second client id connects",
                 "second client sees the order", "cancelled order leaves the open orders",
                 "orderRef on the finished order", "no check order left working"):  # fmt: skip
        assert by_name[name].status == "ok", name
    assert "A different client id can cancel" in by_name["cancel from the second client id"].detail
    assert by_name["fill"].status == "skipped" and working(gw) == []
    assert all(not c.connected for c in gw.clients)


def test_when_another_client_id_cannot_cancel_it_says_so_and_still_cleans_up():
    gw = Gateway(cancel_by_others=False)
    by_name, _ = run(gw, place_orders=True)
    other = by_name["cancel from the second client id"]
    assert other.status == "info" and "can NOT cancel" in other.detail and "live.client_id" in other.detail
    assert by_name["cancel from the placing client id"].status == "ok" and working(gw) == []


def test_a_refused_second_connection_is_reported_and_the_order_is_still_cancelled():
    gw = Gateway()
    gw.refuse_second = True
    by_name, _ = run(gw, place_orders=True)
    assert by_name["second client id connects"].status == "fail"
    assert by_name["cancel from the placing client id"].status == "ok" and working(gw) == []


def test_fill_run_buys_one_share_and_sells_it_again():
    gw = Gateway()
    by_name, checks = run(gw, place_orders=True, fill=True)
    assert [(o.side, o.order_type, o.quantity) for _, o in gw.placed[1:]] == [
        (Side.BUY, OrderType.MARKET, 1.0), (Side.SELL, OrderType.MARKET, 1.0),
    ]  # fmt: skip
    for name in (
        "market order fills",
        "commission report arrives",
        "second client sees the execution",
        "flat again",
    ):
        assert by_name[name].status == "ok", name
    assert not any(c.status == "fail" for c in checks) and working(gw) == []


def test_a_market_order_that_does_not_fill_is_cancelled_and_nothing_is_sold():
    gw = Gateway(market_open=False)
    by_name, _ = run(gw, place_orders=True, fill=True)
    assert (
        by_name["market order fills"].status == "fail"
        and "market closed?" in by_name["market order fills"].detail
    )
    assert [o.side for _, o in gw.placed] == [Side.BUY, Side.BUY]  # the resting order and the buy; no sell
    assert working(gw) == []


def test_an_error_in_the_middle_still_leaves_no_check_order_working():
    gw = Gateway()
    made = gw.client

    def flaky():
        client = made()
        if len(gw.clients) == 1:
            client.executions = lambda account: []  # the first read is fine
            real_refs = client.open_refs
            calls = {"n": 0}

            def open_refs():
                calls["n"] += 1
                if calls["n"] == 2:
                    raise RuntimeError("gateway dropped the request")
                return real_refs()

            client.open_refs = open_refs
        return client

    with pytest.raises(RuntimeError, match="dropped"):
        run_paper_checks(
            flaky, host="127.0.0.1", port=7497, live_port=4001, client_id=17, second_client_id=20,
                         expected_account=None, place_orders=True, wait_s=1.0)  # fmt: skip
    assert len(gw.placed) == 1 and working(gw) == [] and all(not c.connected for c in gw.clients)
