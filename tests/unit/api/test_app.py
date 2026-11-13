from pathlib import Path

import pytest
from fastapi.testclient import TestClient

from quantlab.api.app import create_app
from quantlab.bootstrap import AppContext, initialize
from quantlab.core.audit import AuditEntry
from quantlab.core.secret_store import SecretStore
from tests.fixtures.m1 import EXAMPLE_STRATEGY, configure_fake_engine


@pytest.fixture
def ctx(ql_home, memory_keyring, monkeypatch, tmp_path):
    monkeypatch.setenv("FAKE_DOCKER_STATE", str(tmp_path / "fake"))
    initialize()
    configure_fake_engine(ql_home)
    context = AppContext.open(configure_logging=False)
    yield context
    context.close()


@pytest.fixture
def client(ctx):
    return TestClient(create_app(ctx), base_url="http://127.0.0.1")


def auth(ctx):
    return {"Authorization": f"Bearer {ctx.api_token().get_secret_value()}"}


def test_health_is_public(client):
    r = client.get("/api/health")
    assert r.status_code == 200 and r.json()["status"] == "ok"


@pytest.mark.parametrize(
    "path",
    [
        "/api/strategies",
        "/api/backtests",
        "/api/backtests/x",
        "/api/backtests/x/charts",
        "/api/backtests/x/report",
    ],
)
@pytest.mark.parametrize("header", [None, "Bearer wrong", "Basic abc", "Bearer"])
def test_endpoints_require_valid_token(client, path, header):
    headers = {"Authorization": header} if header else {}
    r = client.get(path, headers=headers)
    assert r.status_code == 401 and r.headers["www-authenticate"] == "Bearer"


def test_fails_closed_without_configured_token(ctx):
    ctx.secrets = SecretStore(backend=type("K", (), {"get_password": lambda *a: None})(), env={})
    r = TestClient(create_app(ctx), base_url="http://127.0.0.1").get(
        "/api/backtests", headers={"Authorization": "Bearer anything"}
    )
    assert r.status_code == 503


def test_foreign_host_header_rejected(ctx):
    evil = TestClient(create_app(ctx), base_url="http://evil.example.com")
    assert evil.get("/api/health").status_code == 400  # DNS-rebinding protection


def test_strategies_and_backtests(ctx, client):
    with ctx.sessions() as s:
        ctx.registry.register(s, "sma", EXAMPLE_STRATEGY)
        s.commit()
    run = ctx.backtests().run("sma")
    assert [x["name"] for x in client.get("/api/strategies", headers=auth(ctx)).json()] == ["sma"]

    listing = client.get("/api/backtests", headers=auth(ctx)).json()
    assert [x["id"] for x in listing] == [run.id] and listing[0]["data_provenance"] == "sample"
    assert client.get("/api/backtests?strategy=sma", headers=auth(ctx)).status_code == 200
    assert client.get("/api/backtests?strategy=nope", headers=auth(ctx)).status_code == 404
    assert client.get("/api/backtests?limit=0", headers=auth(ctx)).status_code == 422

    detail = client.get(f"/api/backtests/{run.id}", headers=auth(ctx)).json()
    assert detail["status"] == "succeeded" and detail["parameters"] == {"fast": "10", "slow": "30"}
    assert detail["manifest"]["data"]["provenance"] == "sample"
    assert {c["metric"] for c in detail["cross_checks"]} == {"total_return", "cagr", "max_drawdown"}
    assert client.get("/api/backtests/unknown", headers=auth(ctx)).status_code == 404

    charts = client.get(f"/api/backtests/{run.id}/charts", headers=auth(ctx)).json()
    assert charts["data_provenance"] == "sample" and charts["charts"]["equity"] and charts["warnings"]
    assert len(charts["orders"]) == 3 and charts["charts"]["trade_stats"]["trades"] == 1
    report = client.get(f"/api/backtests/{run.id}/report", headers=auth(ctx))
    assert report.status_code == 200 and "attachment" in report.headers["content-disposition"]
    assert "Not a performance claim" in report.text
    assert not (ctx.settings.layout.runs_dir / run.id / "reports").exists()  # GET writes nothing
    assert client.get(f"/api/backtests/{run.id}/charts?benchmark=nope", headers=auth(ctx)).status_code == 404


def test_api_is_read_only(client, ctx):
    for method in ("post", "put", "delete", "patch"):
        r = getattr(client, method)("/api/backtests", headers=auth(ctx))
        assert r.status_code == 405


def test_datasets_endpoint(ctx, client, tmp_path):
    from quantlab.data.providers.base import BarRequest, LicenseInfo
    from quantlab.data.providers.csv_file import CsvFileProvider
    from quantlab.data.schema import AssetClass, PriceAdjustment, Provenance, Resolution
    from tests.unit.data.conftest import csv_text, daily_rows

    assert client.get("/api/datasets").status_code == 401
    csv = tmp_path / "spy.csv"
    csv.write_text(csv_text(daily_rows()))
    with ctx.sessions() as s:
        ctx.data.create_dataset(
            s,
            "spy",
            asset_class=AssetClass.EQUITY,
            market="usa",
            resolution=Resolution.DAILY,
            provenance=Provenance.SYNTHETIC,
            price_adjustment=PriceAdjustment.RAW,
            source="fixture",
            license=LicenseInfo("test", False),
        )
        p = CsvFileProvider(csv, calendar="XNYS", symbol="SPY")
        ctx.data.import_bars(s, "spy", p, p.fetch_bars(BarRequest((), Resolution.DAILY)))
        s.commit()
    [d] = client.get("/api/datasets", headers=auth(ctx)).json()
    assert d["name"] == "spy" and d["provenance"] == "synthetic" and d["versions"] == 1
    assert d["latest_rows"] == 6 and d["latest_validation_ok"] is True


@pytest.fixture
def with_dataset(ctx, tmp_path):
    from quantlab.data.providers.base import BarRequest, LicenseInfo
    from quantlab.data.providers.csv_file import CsvFileProvider
    from quantlab.data.schema import AssetClass, PriceAdjustment, Provenance, Resolution
    from tests.unit.data.conftest import csv_text, daily_rows

    csv = tmp_path / "spy.csv"
    csv.write_text(csv_text(daily_rows()))
    with ctx.sessions() as s:
        ctx.data.create_dataset(
            s,
            "spy",
            asset_class=AssetClass.EQUITY,
            market="usa",
            resolution=Resolution.DAILY,
            provenance=Provenance.SYNTHETIC,
            price_adjustment=PriceAdjustment.RAW,
            source="fixture",
            license=LicenseInfo("test", False),
        )
        p = CsvFileProvider(csv, calendar="XNYS", symbol="SPY")
        ctx.data.import_bars(s, "spy", p, p.fetch_bars(BarRequest((), Resolution.DAILY)))
        s.commit()
    return "spy"


def test_dataset_detail_and_bars(ctx, client, with_dataset):
    detail = client.get("/api/datasets/spy", headers=auth(ctx)).json()
    [v] = detail["version_history"]
    assert v["rows"] == 6 and v["symbols"] == ["SPY"] and v["validation"]["ok"] is True
    assert client.get("/api/datasets/nope", headers=auth(ctx)).status_code == 404

    bars = client.get("/api/datasets/spy/bars?symbol=spy", headers=auth(ctx)).json()
    assert bars["symbol"] == "SPY" and bars["provenance"] == "synthetic" and len(bars["bars"]) == 6
    assert bars["bars"][0]["ts"].startswith("2024-07-01T20:00:00") and bars["truncated"] is False
    tail = client.get("/api/datasets/spy/bars?symbol=SPY&limit=2", headers=auth(ctx)).json()
    assert tail["truncated"] is True and [b["close"] for b in tail["bars"]] == [105.0, 106.0]
    assert client.get("/api/datasets/spy/bars?symbol=SPY", headers={}).status_code == 401
    assert client.get("/api/datasets/spy/bars?symbol=SPY&limit=0", headers=auth(ctx)).status_code == 422


def test_security_headers(client):
    r = client.get("/api/health")
    assert r.headers["x-content-type-options"] == "nosniff"
    assert r.headers["referrer-policy"] == "no-referrer"
    assert r.headers["x-frame-options"] == "DENY"
    assert "default-src 'self'" in r.headers["content-security-policy"]
    assert "frame-ancestors 'none'" in r.headers["content-security-policy"]
    assert r.headers["cache-control"] == "no-store"


def test_ui_not_built_page(client):
    r = client.get("/")
    assert r.status_code == 200 and "web UI has not been built" in r.text


@pytest.fixture
def ui_client(ctx, tmp_path):
    ui = tmp_path / "dist"
    (ui / "assets").mkdir(parents=True)
    (ui / "index.html").write_text("<!doctype html><div id=root>QuantLab UI</div>")
    (ui / "assets" / "app.js").write_text("console.log(1)")
    (tmp_path / "secret.txt").write_text("outside the UI dir")
    return TestClient(create_app(ctx, ui), base_url="http://127.0.0.1")


def test_ui_served_same_origin_with_spa_fallback(ctx, ui_client):
    assert "QuantLab UI" in ui_client.get("/").text
    assert "QuantLab UI" in ui_client.get("/data/spy").text  # client-side route
    js = ui_client.get("/assets/app.js")
    assert js.status_code == 200 and "javascript" in js.headers["content-type"]
    assert "default-src 'self'" in ui_client.get("/").headers["content-security-policy"]
    # API paths never fall back to the UI and keep requiring the token
    assert ui_client.get("/api/nope", headers=auth(ctx)).status_code == 404
    assert ui_client.get("/api/datasets").status_code == 401
    # no path traversal out of the UI directory
    assert "outside the UI dir" not in ui_client.get("/../secret.txt").text
    assert "outside the UI dir" not in ui_client.get("/%2e%2e/secret.txt").text


def test_dataset_actions_and_adjusted_bars(ctx, client, tmp_path):
    from dataclasses import replace

    from quantlab.data.providers.base import BarRequest, LicenseInfo
    from quantlab.data.providers.csv_file import CsvFileProvider, load_actions_csv
    from quantlab.data.schema import AssetClass, PriceAdjustment, Provenance, Resolution
    from tests.unit.data.conftest import csv_text, daily_rows

    csv = tmp_path / "spy.csv"
    csv.write_text(csv_text(daily_rows()))
    acts = tmp_path / "a.csv"
    acts.write_text("ex_date,kind,value\n2024-07-05,split,2\n")
    with ctx.sessions() as s:
        ctx.data.create_dataset(
            s,
            "spy",
            asset_class=AssetClass.EQUITY,
            market="usa",
            resolution=Resolution.DAILY,
            provenance=Provenance.SYNTHETIC,
            price_adjustment=PriceAdjustment.RAW,
            source="fixture",
            license=LicenseInfo("test", False),
        )
        p = CsvFileProvider(csv, calendar="XNYS", symbol="SPY")
        ctx.data.import_bars(
            s,
            "spy",
            p,
            replace(p.fetch_bars(BarRequest((), Resolution.DAILY)), actions=load_actions_csv(acts, "SPY")),
        )
        s.commit()
    detail = client.get("/api/datasets/spy", headers=auth(ctx)).json()
    assert detail["corporate_actions"] == [
        {"symbol": "SPY", "ex_date": "2024-07-05", "kind": "split", "value": 2.0}
    ]
    bars = client.get("/api/datasets/spy/bars?symbol=SPY&adjust=split", headers=auth(ctx)).json()
    assert bars["adjustment"] == "split" and bars["bars"][0]["close"] == pytest.approx(50.5)
    assert client.get("/api/datasets/spy/bars?symbol=SPY&adjust=bad", headers=auth(ctx)).status_code == 422


def test_strategy_editor_endpoints(ctx, client):
    h = auth(ctx)
    templates = client.get("/api/strategy-templates", headers=h).json()
    assert {t["name"] for t in templates} == {
        "ml_signal", "momentum_rotation", "rsi_mean_reversion", "pairs_zscore",
    }  # fmt: skip
    r = client.post("/api/strategies", json={"name": "my-rsi", "template": "rsi_mean_reversion"}, headers=h)
    assert r.status_code == 201 and r.json()["name"] == "my-rsi"
    assert r.json()["path"].startswith(str(ctx.settings.layout.strategies_dir))
    assert (
        client.post(
            "/api/strategies", json={"name": "my-rsi", "template": "rsi_mean_reversion"}, headers=h
        ).status_code
        == 409
    )
    assert (
        client.post("/api/strategies", json={"name": "x", "template": "nope"}, headers=h).status_code == 404
    )

    files = {f["path"]: f for f in client.get("/api/strategies/my-rsi/files", headers=h).json()}
    assert {"main.py", "strategy.toml"} <= set(files)
    main = client.get("/api/strategies/my-rsi/files/main.py", headers=h).json()
    assert "RsiMeanReversion" in main["content"] and main["sha256"] == files["main.py"]["sha256"]

    new = main["content"] + "\n# edited\n"
    saved = client.put(
        "/api/strategies/my-rsi/files/main.py",
        json={"content": new, "expected_sha256": main["sha256"]},
        headers=h,
    )
    assert saved.status_code == 200 and saved.json()["syntax_error"] is None
    stale = client.put(
        "/api/strategies/my-rsi/files/main.py",
        json={"content": "x", "expected_sha256": main["sha256"]},
        headers=h,
    )
    assert stale.status_code == 409
    bad = client.put(
        "/api/strategies/my-rsi/files/..%2F..%2Fevil.py",
        json={"content": "x", "expected_sha256": None},
        headers=h,
    )
    assert bad.status_code in (404, 422)
    assert client.get("/api/strategies/nope/files", headers=h).status_code == 404
    assert (
        client.put(
            "/api/strategies/my-rsi/files/main.py", json={"content": "x", "expected_sha256": None}
        ).status_code
        == 401
    )


def test_optimization_and_robustness_endpoints(ctx, client, monkeypatch):
    from quantlab.optimize.objective import Objective
    from quantlab.optimize.service import StudySpec
    from quantlab.optimize.space import Space

    with ctx.sessions() as s:
        ctx.registry.register(s, "sma", EXAMPLE_STRATEGY)
        s.commit()
    opt = ctx.optimizer().sweep(StudySpec("sma", Space.parse(["fast=5,10"]), Objective.parse("sharpe")))
    h = auth(ctx)
    listing = client.get("/api/optimizations", headers=h).json()
    assert [o["id"] for o in listing] == [opt.id] and listing[0]["objective"] == "sharpe"
    detail = client.get(f"/api/optimizations/{opt.id}", headers=h).json()
    assert len(detail["trials"]) == 2 and detail["summary"]["trials"] == 2
    assert client.get("/api/optimizations/nope", headers=h).status_code == 404
    run_id = detail["trials"][0]["run_id"]
    rob = client.get(f"/api/backtests/{run_id}/robustness?samples=20", headers=h).json()
    assert rob["run_id"] == run_id and rob["warnings"]
    assert client.get(f"/api/backtests/{run_id}/robustness?samples=999999", headers=h).status_code == 422


def test_compare_endpoint(ctx, client):
    with ctx.sessions() as s:
        ctx.registry.register(s, "sma", EXAMPLE_STRATEGY)
        s.commit()
    a, b = ctx.backtests().run("sma"), ctx.backtests().run("sma", {"fast": "5"})
    h = auth(ctx)
    out = client.get(f"/api/compare?runs={a.id},{b.id}", headers=h).json()
    assert [r["id"] for r in out["runs"]] == [a.id, b.id] and len(out["equity"]) == 2 and out["warnings"]
    assert "fast=5" in out["runs"][1]["label"]
    assert client.get(f"/api/compare?runs={a.id}", headers=h).status_code == 404
    assert client.get(f"/api/compare?runs={a.id},{a.id}", headers=h).status_code == 404


def test_lifecycle_endpoint_is_read_only(ctx, client):
    with ctx.sessions() as s:
        ctx.registry.register(s, "sma", EXAMPLE_STRATEGY)
        s.commit()
    h = auth(ctx)
    assert client.get("/api/strategies", headers=h).json()[0]["stage"] == "research"
    st = client.get("/api/strategies/sma/lifecycle", headers=h).json()
    assert st["stage"] == "research" and st["next_stage"] == "backtested" and st["history"] == []
    assert st["gates"]["require_real_data"] is True
    assert client.get("/api/strategies/nope/lifecycle", headers=h).status_code == 404
    for method in ("post", "put", "patch", "delete"):
        assert getattr(client, method)("/api/strategies/sma/lifecycle", headers=h).status_code == 405


def test_paper_and_risk_endpoints_are_read_only(ctx, client, tmp_path):
    from datetime import UTC, datetime

    from quantlab.brokers.base import Side
    from quantlab.brokers.paper import PaperBroker
    from quantlab.data.market_data import DataState, Quote
    from quantlab.oms.service import OMS, OrderRequest
    from quantlab.risk.gate import RiskGate

    h = auth(ctx)
    risk = client.get("/api/risk", headers=h).json()
    assert risk["kill_switch"]["engaged"] is False and risk["limits"]["valid"] is False  # no limits file yet

    limits = ctx.settings.risk_limits_file
    limits.write_text(
        "[limits]\nmax_order_quantity = 10\nmax_order_notional = 1000.0\nmax_position_notional = 1000.0\n"
        "max_gross_exposure_fraction = 1.0\nmax_open_orders = 5\nmax_orders_per_minute = 5\n"
        "daily_loss_limit_fraction = 0.05\nmax_drawdown_fraction = 0.10\nmax_rejections_per_hour = 50\n"
        "allow_margin = false\nmax_quote_age_s = 60.0\nmax_spread_bps = 100.0\n"
        "allow_short = false\n"
        'require_live_quotes = false\ntrading_calendar = "none"\n'
    )

    def quote(symbol):  # synthetic SIMULATED quote
        now = datetime.now(UTC)
        return Quote(symbol, DataState.SIMULATED, "test", now, now, bid=9.99, ask=10.01, last=10.0)

    broker = PaperBroker(tmp_path / "p.json", quote, starting_cash=ctx.settings.paper.starting_cash)
    oms = OMS(
        ctx.sessions,
        broker,
        RiskGate(limits),
        quote,
        account="paper",
        starting_cash=ctx.settings.paper.starting_cash,
    )
    filled = oms.submit(OrderRequest("a1", "SPY", Side.BUY, 5))
    rejected = oms.submit(OrderRequest("a2", "SPY", Side.BUY, 50))

    orders = client.get("/api/paper/orders", headers=h).json()
    assert {o["state"] for o in orders} == {"FILLED", "RISK_REJECTED"} and all(
        o["mode"] == "paper" for o in orders
    )
    detail = client.get(f"/api/paper/orders/{filled.order.id}", headers=h).json()
    assert [e["state"] for e in detail["events"]][-1] == "FILLED" and len(detail["fills"]) == 1
    assert detail["risk_decisions"][0]["approved"] is True
    bad = client.get(f"/api/paper/orders/{rejected.order.id}", headers=h).json()
    assert bad["risk_decisions"][0]["approved"] is False
    assert client.get("/api/paper/orders/nope", headers=h).status_code == 404
    portfolio = client.get("/api/paper/portfolio", headers=h).json()
    assert portfolio["mode"] == "paper" and portfolio["positions"][0]["quantity"] == 5
    risk = client.get("/api/risk", headers=h).json()
    assert risk["limits"]["valid"] and len(risk["decisions"]) == 2
    for path in ("/api/paper/orders", "/api/risk", "/api/paper/portfolio"):
        for method in ("post", "put", "delete", "patch"):
            assert getattr(client, method)(path, headers=h).status_code == 405


def test_web_console_can_only_engage_the_kill_switch(ctx, client):
    """DEC-0028: the one trading write in the API reduces risk; disengage, orders and limits stay CLI-only."""

    h = auth(ctx)
    path = "/api/risk/kill-switch/engage"
    assert client.post(path, json={"reason": "x", "confirm": "ENGAGE KILL SWITCH"}).status_code == 401
    wrong = client.post(path, headers=h, json={"reason": "x", "confirm": "yes", "cancel_orders": False})
    assert wrong.status_code == 422 and "ENGAGE KILL SWITCH" in wrong.json()["detail"]
    blank = client.post(path, headers=h, json={"reason": " ", "confirm": "ENGAGE KILL SWITCH"})
    assert blank.status_code == 422
    assert client.get("/api/risk", headers=h).json()["kill_switch"]["engaged"] is False
    ok = client.post(
        path,
        headers=h,
        json={"reason": "market halt", "confirm": "ENGAGE KILL SWITCH", "cancel_orders": False},
    )
    assert ok.status_code == 200 and ok.json()["engaged"] is True
    status = client.get("/api/risk", headers=h).json()["kill_switch"]
    assert status["engaged"] is True and status["reason"] == "market halt"
    with ctx.sessions() as s:
        entry = s.query(AuditEntry).filter_by(action="risk.kill_switch.engage").one()
        assert "web console" in entry.details
    for p in (
        "/api/risk/kill-switch/disengage",
        "/api/risk/kill-switch",
        "/api/paper/orders/new",
        "/api/risk/limits",
    ):
        assert client.post(p, headers=h, json={}).status_code in (404, 405)
    assert not [r for r in client.app.routes if "disengage" in getattr(r, "path", "")]


def test_engage_from_the_console_cancels_working_paper_orders(ctx, client):
    h = auth(ctx)
    r = client.post(
        "/api/risk/kill-switch/engage", headers=h, json={"reason": "x", "confirm": "ENGAGE KILL SWITCH"}
    )
    body = r.json()
    assert r.status_code == 200 and body["engaged"] is True
    assert body["error"] is None and body["cancelled"] == {} and body["still_working"] == {}


def test_engage_reason_length_is_bounded(ctx, client):
    h = auth(ctx)
    r = client.post(
        "/api/risk/kill-switch/engage", headers=h, json={"reason": "x" * 501, "confirm": "ENGAGE KILL SWITCH"}
    )
    assert r.status_code == 422


def test_supervisor_status_endpoint(ctx, client):
    h = auth(ctx)
    r = client.get("/api/paper/supervisor", headers=h)
    assert r.status_code == 200 and r.json() == {"running": False, "healthy": False, "status": None}
    assert client.post("/api/paper/supervisor", headers=h).status_code == 405


def test_deployments_endpoints_are_read_only_and_path_safe(ctx, client):
    import json as _json
    from datetime import UTC, datetime, timedelta

    h = auth(ctx)
    assert client.get("/api/paper/deployments", headers=h).json() == []
    run = ctx.settings.home / "deployments" / "dep-1" / "20261108T100000Z"
    run.mkdir(parents=True)
    now = datetime.now(UTC)
    (run / "status.json").write_text(_json.dumps({"deployment": "dep-1", "state": "running", "strategy": "s",
                                                  "heartbeat_at": now.isoformat()}))  # fmt: skip
    (run / "engine.log").write_text(
        "\n".join(f"line {i}" for i in range(497))
        + '\n{"token": "s3cr3t-Tok_1", "run": "r1"}\nline 498\nline 499'
    )
    old = ctx.settings.home / "deployments" / "dep-2" / "20261101T100000Z"
    old.mkdir(parents=True)
    stale_beat = (now - timedelta(hours=1)).isoformat()
    (old / "status.json").write_text(
        _json.dumps({"deployment": "dep-2", "state": "running", "heartbeat_at": stale_beat})
    )
    from quantlab.oms.pausing import pause

    with ctx.sessions() as s:
        pause(s, "dep-1", actor="owner", reason="review", channel="test")
        s.commit()
    rows = {r["deployment"]: r for r in client.get("/api/paper/deployments", headers=h).json()}
    assert rows["dep-1"]["paused"] is True and rows["dep-1"]["pause_reason"] == "review"
    assert rows["dep-2"]["paused"] is False
    assert rows["dep-1"]["running"] is True and rows["dep-1"]["run"] == "20261108T100000Z"
    assert rows["dep-2"]["running"] is False and rows["dep-2"]["state"] == "lost"  # no heartbeat: crashed
    log = client.get("/api/paper/deployments/dep-1/20261108T100000Z/log?lines=3", headers=h).json()
    assert log["lines"] == ['{"token": "<redacted>", "run": "r1"}', "line 498", "line 499"]  # 5c-5 m3
    for bad in (
        "..%2F..%2Fsecret/20261108T100000Z",
        "dep-1/..",
        "dep-1/20261108T100000Z%2F..",
        "Dep/20261108T100000Z",
    ):
        assert client.get(f"/api/paper/deployments/{bad}/log", headers=h).status_code == 404
    assert client.post("/api/paper/deployments", headers=h).status_code == 405


def test_health_checks_need_the_token_and_report_every_check(ctx, client):
    assert client.get("/api/health/checks").status_code == 401
    assert client.get("/api/health").json()["status"] == "ok"  # liveness ping stays public (no details)
    data = client.get("/api/health/checks", headers=auth(ctx)).json()
    names = [c["name"] for c in data["checks"]]
    assert names == [
        "database",
        "risk limits",
        "kill switch",
        "supervisor",
        "watchdog",
        "deployments",
        "engine",
    ]
    assert data["status"] in ("ok", "warn", "fail")
    assert client.post("/api/health/checks", headers=auth(ctx)).status_code == 405


def _wait_job(client, ctx, job_id, timeout=60):
    import time

    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        job = client.get(f"/api/jobs/{job_id}", headers=auth(ctx)).json()
        if job["state"] in ("succeeded", "failed", "cancelled"):
            return job
        time.sleep(0.1)
    raise AssertionError(f"job {job_id} did not finish: {job}")


def test_backtest_and_sweep_jobs_run_in_the_background(ctx, client):
    """CORE-007: the console starts backtests and optimizations; the job links to the stored result."""
    with ctx.sessions() as s:
        ctx.registry.register(s, "sma", EXAMPLE_STRATEGY)
        s.commit()
    h = auth(ctx)
    assert client.post("/api/jobs/backtest", json={"strategy": "sma"}).status_code == 401
    r = client.post("/api/jobs/backtest", json={"strategy": "sma", "parameters": {"fast": "5"}}, headers=h)
    assert r.status_code == 201 and r.json()["state"] in ("queued", "running")
    job = _wait_job(client, ctx, r.json()["id"])
    assert job["state"] == "succeeded", job
    run = client.get(f"/api/backtests/{job['result_id']}", headers=h).json()
    assert run["parameters"]["fast"] == "5"
    sweep = client.post("/api/jobs/sweep", headers=h,
                        json={"strategy": "sma", "space": ["fast=5,10"], "objective": "sharpe"})  # fmt: skip
    assert sweep.status_code == 201
    done = _wait_job(client, ctx, sweep.json()["id"])
    assert done["state"] == "succeeded" and done["kind"] == "optimization", done
    opt = client.get(f"/api/optimizations/{done['result_id']}", headers=h).json()
    assert opt["status"] == "succeeded"
    assert [j["id"] for j in client.get("/api/jobs", headers=h).json()] == [
        sweep.json()["id"],
        r.json()["id"],
    ]


def test_job_requests_are_validated_before_anything_runs(ctx, client):
    with ctx.sessions() as s:
        ctx.registry.register(s, "sma", EXAMPLE_STRATEGY)
        s.commit()
    h = auth(ctx)
    assert client.post("/api/jobs/backtest", json={"strategy": "nope"}, headers=h).status_code == 404
    bad_space = {"strategy": "sma", "space": ["fast"], "objective": "sharpe"}
    assert client.post("/api/jobs/sweep", json=bad_space, headers=h).status_code == 400
    bad_objective = {"strategy": "sma", "space": ["fast=5,10"], "objective": "__import__('os')"}
    assert client.post("/api/jobs/sweep", json=bad_objective, headers=h).status_code == 400
    no_samples = {"strategy": "sma", "space": ["fast=5,10"], "method": "random"}
    assert client.post("/api/jobs/sweep", json=no_samples, headers=h).status_code == 400
    wf = {"strategy": "sma", "space": ["fast=5,10"], "start": "2020-01-10", "end": "2020-01-01",
          "train_days": 5, "test_days": 5}  # fmt: skip
    assert client.post("/api/jobs/walk-forward", json=wf, headers=h).status_code == 400
    assert client.get("/api/jobs/unknown", headers=h).status_code == 404
    assert client.get("/api/jobs", headers=h).json() == []  # nothing was queued


def test_running_and_queued_jobs_can_be_cancelled(ctx, client, monkeypatch):
    """A running backtest's engine is stopped; a queued job never starts."""
    monkeypatch.setenv("FAKE_DOCKER_SLEEP", "30")
    with ctx.sessions() as s:
        ctx.registry.register(s, "sma", EXAMPLE_STRATEGY)
        s.commit()
    h = auth(ctx)
    first = client.post("/api/jobs/backtest", json={"strategy": "sma"}, headers=h).json()
    queued = client.post("/api/jobs/backtest", json={"strategy": "sma"}, headers=h).json()  # max_jobs = 1
    assert client.post(f"/api/jobs/{queued['id']}/cancel", headers=h).json()["state"] == "cancelled"
    import time

    deadline = time.monotonic() + 20
    while client.get(f"/api/jobs/{first['id']}", headers=h).json()["state"] != "running":
        assert time.monotonic() < deadline
        time.sleep(0.1)
    time.sleep(1.0)  # the engine has started
    client.post(f"/api/jobs/{first['id']}/cancel", headers=h)
    job = _wait_job(client, ctx, first["id"], timeout=60)
    assert job["state"] == "cancelled" and job["result_id"], job
    run = client.get(f"/api/backtests/{job['result_id']}", headers=h).json()
    assert run["status"] == "cancelled"
    assert client.get(f"/api/jobs/{queued['id']}", headers=h).json()["started_at"] is None


def test_every_api_route_is_registered_before_the_ui_catch_all(ctx, tmp_path):
    """The SPA fallback (GET /{path}) must never shadow an API route (it did for /api/jobs at first)."""
    from fastapi.routing import APIRoute

    ui = tmp_path / "ui"
    ui.mkdir()
    (ui / "index.html").write_text("<!doctype html><title>x</title>")
    app = create_app(ctx, ui_dir=ui)
    paths = [r.path for r in app.routes if isinstance(r, APIRoute)]
    assert paths[-1] == "/{path:path}"
    h = auth(ctx)
    assert TestClient(app, base_url="http://127.0.0.1").get("/api/jobs", headers=h).json() == []


def test_platform_endpoints_are_token_protected_and_cannot_write(ctx, client):
    for path in ("/api/ml/models", "/api/ops/status", "/api/ai/status", "/api/ai/proposals"):
        assert client.get(path).status_code == 401
        assert client.get(path, headers=auth(ctx)).status_code == 200
    routes = {(m, r.path) for r in client.app.routes for m in getattr(r, "methods", None) or ()}
    assert not [
        p for m, p in routes if m in {"POST", "PUT", "PATCH", "DELETE"} and p.startswith("/api/ai/proposals")
    ]
    assert not [p for m, p in routes if m != "GET" and p.startswith(("/api/ml", "/api/ops"))]


def test_ai_status_lists_only_read_and_propose_tools(ctx, client):
    body = client.get("/api/ai/status", headers=auth(ctx)).json()
    assert body["provider"] == "none"
    assert {t["capability"] for t in body["tools"]} == {"read", "propose"}


def test_ai_ask_without_configuration_is_a_conflict(ctx, client):
    response = client.post("/api/ai/ask", headers=auth(ctx), json={"question": "hi"})
    assert response.status_code == 409 and "not configured" in response.json()["detail"]


def test_ai_ask_runs_the_assistant(ctx, client, monkeypatch):
    from quantlab.ai.providers import ChatResponse

    class Fake:
        name, model = "fake", "m"

        def chat(self, system, messages, tools):
            return ChatResponse("hello")

    monkeypatch.setattr(ctx, "ai_provider", Fake)
    response = client.post("/api/ai/ask", headers=auth(ctx), json={"question": "hi", "role": "docs"})
    assert response.status_code == 200 and response.json()["text"] == "hello"
    bad = client.post("/api/ai/ask", headers=auth(ctx), json={"question": "hi", "role": "trader"})
    assert bad.status_code == 400


def test_unknown_proposal_is_404(ctx, client):
    assert client.get("/api/ai/proposals/01J0000000000000000000000A", headers=auth(ctx)).status_code == 404
    assert client.get("/api/portfolio/combine?runs=a,b", headers=auth(ctx)).status_code == 400


# ---- research set-up from the console (DEC-0044) ---------------------------------------------------
def _long_csv(n=420, seed=2):
    import numpy as np
    import pandas as pd

    rng = np.random.default_rng(seed)
    close = 100 * np.exp(np.cumsum(rng.normal(0.0003, 0.012, n)))
    lines = ["date,open,high,low,close,volume"]
    for day, c in zip(pd.bdate_range("2021-01-04", periods=n), close, strict=True):
        lines.append(
            f"{day.date().isoformat()},{c:.4f},{c * 1.01:.4f},{c * 0.99:.4f},{c:.4f},{1000 + int(c)}"
        )
    return "\n".join(lines) + "\n"


NEW_WRITES = [
    ("/api/strategies/register", {"name": "x", "path": "."}),
    ("/api/strategies/x/models", {"model": "m"}),
    ("/api/datasets", {"name": "d", "provenance": "synthetic", "source": "t"}),
    ("/api/datasets/d/import", {"content": "a,b\n"}),
    ("/api/jobs/data-fetch", {"dataset": "d", "symbols": ["SPY"]}),
    ("/api/jobs/ml-train", {"name": "m", "dataset": "d"}),
]


def test_console_set_up_routes_need_the_token(ctx, client):
    for path in ("/api/engine", "/api/extensions"):
        assert client.get(path).status_code == 401
    for path, body in NEW_WRITES:
        assert client.post(path, json=body).status_code == 401, path


def test_engine_status_says_what_to_change(ctx, client, ql_home, memory_keyring):
    h = auth(ctx)
    ready = client.get("/api/engine", headers=h).json()
    assert ready["ready"] is True and ready["launcher"] == "docker" and ready["hint"] == ""

    config = ql_home / "quantlab.toml"
    text = config.read_text(encoding="utf-8")
    config.write_text(
        "\n".join(line for line in text.splitlines() if not line.startswith(("image", "docker_command")))
    )
    plain = AppContext.open(configure_logging=False)
    try:
        other = TestClient(create_app(plain), base_url="http://127.0.0.1")
        status = other.get("/api/engine", headers=h).json()
        assert status["ready"] is False and "engine.lean.image is not set" in status["detail"]
        assert status["hint"] == ""  # nothing else is installed
        native = ql_home / "engine" / "lean-native"
        native.mkdir(parents=True)
        (native / "lean-native.json").write_text("{}", encoding="utf-8")
        hint = other.get("/api/engine", headers=h).json()["hint"]
        assert 'launcher = "native"' in hint and str(config) in hint and "restart" in hint
        assert config.read_text(encoding="utf-8") == "\n".join(
            line for line in text.splitlines() if not line.startswith(("image", "docker_command"))
        )  # reading the status changes nothing
    finally:
        plain.close()


def test_strategies_carry_their_parameters_and_a_folder_can_be_registered(ctx, client, tmp_path):
    h = auth(ctx)
    made = client.post(
        "/api/strategies/register", headers=h, json={"name": "sma", "path": str(EXAMPLE_STRATEGY)}
    )
    assert made.status_code == 201 and made.json()["name"] == "sma"
    assert made.json()["parameters"]["fast"] and made.json()["parameters"]["slow"]
    listed = client.get("/api/strategies", headers=h).json()
    assert listed[0]["parameters"] == made.json()["parameters"]
    again = client.post(
        "/api/strategies/register", headers=h, json={"name": "sma", "path": str(EXAMPLE_STRATEGY)}
    )
    assert again.status_code == 400 and "already" in again.json()["detail"]
    missing = client.post(
        "/api/strategies/register", headers=h, json={"name": "nope", "path": str(tmp_path / "no")}
    )
    assert missing.status_code == 400
    with ctx.sessions() as s:
        assert [e.action for e in s.query(AuditEntry).filter(AuditEntry.action.like("strategy.%"))]


def test_datasets_are_created_and_imported_from_the_console(ctx, client):
    from tests.unit.data.conftest import csv_text, daily_rows

    h = auth(ctx)
    assert client.post("/api/datasets", headers=h, json={"name": "spy", "source": "t"}).status_code == 422
    bad = client.post(
        "/api/datasets", headers=h, json={"name": "Bad Name", "provenance": "synthetic", "source": "t"}
    )
    assert bad.status_code == 400
    made = client.post(
        "/api/datasets", headers=h, json={"name": "spy", "provenance": "synthetic", "source": "console test"}
    )
    assert (
        made.status_code == 201 and made.json()["provenance"] == "synthetic" and made.json()["versions"] == 0
    )
    assert made.json()["calendar"] == "XNYS"
    assert (
        client.post("/api/datasets", headers=h, json=made.json() | {"source": "x"}).status_code == 400
    )  # exists

    body = {"filename": "C:\\Users\\me\\spy.csv", "content": csv_text(daily_rows()), "symbol": "SPY"}
    done = client.post("/api/datasets/spy/import", headers=h, json=body)
    assert done.status_code == 200, done.text
    assert done.json()["created"] is True and done.json()["rows"] == 6
    assert any("ignored" in note for note in done.json()["notes"])  # the adjusted-close column
    assert client.post("/api/datasets/spy/import", headers=h, json=body).json()["created"] is False
    detail = client.get("/api/datasets/spy", headers=h).json()
    assert detail["latest_rows"] == 6 and detail["version_history"][-1]["symbols"] == ["SPY"]

    broken = csv_text(["2024-07-10,10,5,9,9.5,9.5,100"])  # high below low
    refused = client.post("/api/datasets/spy/import", headers=h, json=body | {"content": broken})
    assert refused.status_code == 422 and "high" in refused.json()["detail"].lower()
    assert client.get("/api/datasets/spy", headers=h).json()["latest_rows"] == 6  # nothing half imported
    no_symbol = client.post("/api/datasets/spy/import", headers=h, json={"content": csv_text(daily_rows())})
    assert no_symbol.status_code == 400 and "symbol" in no_symbol.json()["detail"]
    assert client.post("/api/datasets/nope/import", headers=h, json=body).status_code == 404
    with ctx.sessions() as s:
        actors = {e.actor for e in s.query(AuditEntry).filter(AuditEntry.action.like("dataset.%"))}
    assert actors == {"owner (web console)"}


def test_models_are_trained_and_attached_from_the_console(ctx, client, ql_home):
    h = auth(ctx)
    new = {"name": "syn", "provenance": "synthetic", "source": "t", "calendar": "weekdays"}
    assert client.post("/api/datasets", headers=h, json=new).status_code == 201
    loaded = client.post(
        "/api/datasets/syn/import", headers=h, json={"content": _long_csv(), "symbol": "AAA"}
    )
    assert loaded.json()["rows"] == 420
    (ql_home / "plugins" / "mine.py").write_text(
        "import pandas as pd\nimport quantlab as ql\n\n@ql.feature_set('mine')\ndef mine(bars):\n"
        "    close = bars['close'].astype(float)\n"
        "    ret = close.pct_change()\n"
        "    return pd.DataFrame({'mom_5': close.pct_change(5), 'vol_10': ret.rolling(10).std()})\n",
        encoding="utf-8",
    )
    (ql_home / "plugins" / "broken.py").write_text("1 / 0\n", encoding="utf-8")
    ext = client.get("/api/extensions", headers=h).json()
    names = {(e["kind"], e["name"]): e["origin"] for e in ext["extensions"]}
    assert (
        names[("feature set", "mine")] == "quantlab_plugins.mine"
        and names[("model kind", "ridge")] == "built-in"
    )
    assert names[("data provider", "tiingo")] == "built-in"
    assert [p["error"] for p in ext["plugins"] if p["error"]] and ext["folder"] == str(ql_home / "plugins")

    base = {"name": "web-model", "dataset": "syn", "kind": "logistic", "feature_set": "mine", "splits": 3}
    for change, code, text in (
        ({"kind": "magic"}, 400, "unknown model kind 'magic'"),
        ({"label": "magic"}, 400, "unknown label 'magic'"),
        ({"feature_set": "magic"}, 400, "unknown feature set 'magic'"),
        ({"dataset": "nope"}, 404, "unknown dataset"),
    ):
        refused = client.post("/api/jobs/ml-train", headers=h, json=base | change)
        assert refused.status_code == code and text in refused.json()["detail"]
    assert client.post("/api/jobs/ml-train", headers=h, json=base | {"lookback": 0}).status_code == 422
    assert client.get("/api/jobs", headers=h).json() == []  # nothing was queued

    started = client.post("/api/jobs/ml-train", headers=h, json=base | {"lookback": 2, "params": {"C": 0.5}})
    assert started.status_code == 201 and started.json()["kind"] == "ml"
    job = _wait_job(client, ctx, started.json()["id"], timeout=180)
    assert job["state"] == "succeeded", job
    (model,) = client.get("/api/ml/models", headers=h).json()
    assert (
        model["id"] == job["result_id"]
        and model["name"] == "web-model"
        and model["data_provenance"] == "synthetic"
    )
    assert model["metrics"]["scope"].startswith("out-of-fold")
    with ctx.sessions() as s:
        assert s.query(AuditEntry).filter_by(action="ml.train").count() == 1

    failed = client.post("/api/jobs/ml-train", headers=h, json=base | {"name": "bad", "kind": "ridge"})
    done = _wait_job(client, ctx, failed.json()["id"], timeout=180)
    assert done["state"] == "failed" and "does regression" in done["error"]

    made = client.post("/api/strategies", headers=h, json={"name": "my-ml", "template": "ml_signal"}).json()
    attached = client.post("/api/strategies/my-ml/models", headers=h, json={"model": "web-model"})
    assert attached.status_code == 201, attached.text
    assert (Path(made["path"]) / "models" / "web-model" / "model.joblib").is_file()
    again = client.post("/api/strategies/my-ml/models", headers=h, json={"model": "web-model"})
    assert again.status_code == 409 and "never overwritten" in again.json()["detail"]
    assert client.post("/api/strategies/my-ml/models", headers=h, json={"model": "nope"}).status_code == 409
    assert (
        client.post("/api/strategies/nope/models", headers=h, json={"model": "web-model"}).status_code == 404
    )


def test_data_is_fetched_from_a_provider_as_a_job(ctx, client, ql_home):
    h = auth(ctx)
    (ql_home / "plugins" / "vendor.py").write_text(
        "import pandas as pd\nimport quantlab as ql\n"
        "from quantlab.data.providers.base import LicenseInfo, RawBars\n\n"
        "class Walk:\n    name = 'walk'\n    license = LicenseInfo('generated for a test', False)\n\n"
        "    def fetch_bars(self, request):\n"
        "        ts = pd.date_range('2024-07-01 20:00', periods=3, freq='D', tz='UTC')\n"
        "        rows = [{'symbol': s, 'ts': t, 'open': 10.0, 'high': 11.0, 'low': 9.0, 'close': 10.5,\n"
        "                 'volume': 100.0} for s in request.symbols for t in ts]\n"
        "        return RawBars(pd.DataFrame(rows), source='walk')\n\n"
        "@ql.data_provider('walk')\ndef walk(ctx):\n    return Walk()\n",
        encoding="utf-8",
    )
    client.post(
        "/api/datasets", headers=h, json={"name": "fetched", "provenance": "synthetic", "source": "walk"}
    )
    body = {"dataset": "fetched", "symbols": ["SPY", "QQQ"], "provider": "walk", "start": "2024-07-01"}
    unknown = client.post("/api/jobs/data-fetch", headers=h, json=body | {"provider": "nope"})
    assert unknown.status_code == 400 and "unknown data provider 'nope'" in unknown.json()["detail"]
    assert client.post("/api/jobs/data-fetch", headers=h, json=body | {"dataset": "nope"}).status_code == 404
    assert client.post("/api/jobs/data-fetch", headers=h, json=body | {"start": "July"}).status_code == 422
    started = client.post("/api/jobs/data-fetch", headers=h, json=body)
    assert started.status_code == 201 and started.json()["kind"] == "data"
    job = _wait_job(client, ctx, started.json()["id"])
    assert job["state"] == "succeeded" and job["result_id"] == "fetched", job
    assert client.get("/api/datasets/fetched", headers=h).json()["latest_rows"] == 6
    # The default provider (tiingo) has no key in this home: the job fails and says why.
    keyless = client.post("/api/jobs/data-fetch", headers=h, json={"dataset": "fetched", "symbols": ["SPY"]})
    failed = _wait_job(client, ctx, keyless.json()["id"])
    assert failed["state"] == "failed" and "tiingo/api-key" in failed["error"]


def test_the_console_still_cannot_trade_or_change_safety_settings(ctx, client):
    """DEC-0028 and DEC-0044: the new writes are research set-up only."""
    routes = {(m, r.path) for r in client.app.routes for m in getattr(r, "methods", None) or ()}
    writes = sorted(p for m, p in routes if m in {"POST", "PUT", "PATCH", "DELETE"})
    assert writes == [
        "/api/ai/ask",
        "/api/datasets",
        "/api/datasets/{name}/import",
        "/api/jobs/backtest",
        "/api/jobs/data-fetch",
        "/api/jobs/ml-train",
        "/api/jobs/sweep",
        "/api/jobs/walk-forward",
        "/api/jobs/{job_id}/cancel",
        "/api/risk/kill-switch/engage",
        "/api/strategies",
        "/api/strategies/register",
        "/api/strategies/{name}/files/{path:path}",
        "/api/strategies/{name}/models",
    ]
    forbidden = (
        "/api/paper",
        "/api/live",
        "/api/settings",
        "/api/ml",
        "/api/ops",
        "/api/secret",
        "/api/engine",
    )
    assert not [p for p in writes if p.startswith(forbidden)]
