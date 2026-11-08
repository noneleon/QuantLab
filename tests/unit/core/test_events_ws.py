"""CORE-006 event bus, job notifications and the token-gated WebSocket (CORE-009)."""

import threading
import time

import pytest
from fastapi.testclient import TestClient
from starlette.websockets import WebSocketDisconnect

from quantlab.api.app import create_app
from quantlab.bootstrap import AppContext, initialize
from quantlab.core.events import EventBus
from quantlab.core.jobs import JobRunner


def test_subscribers_get_only_their_topics():
    bus = EventBus()
    jobs, everything = bus.subscribe(frozenset({"job"})), bus.subscribe()
    bus.publish("job", {"id": 1})
    bus.publish("other", {"id": 2})
    assert [e.topic for e in jobs.drain()[0]] == ["job"]
    assert [e.topic for e in everything.drain()[0]] == ["job", "other"]
    assert jobs.drain() == ([], 0)


def test_a_slow_subscriber_loses_oldest_and_is_told():
    bus = EventBus()
    sub = bus.subscribe()
    for i in range(1205):
        bus.publish("x", {"i": i})
    events, dropped = sub.drain()
    assert dropped == 205 and len(events) == 1000 and events[0].data["i"] == 205


def test_closed_subscription_receives_nothing():
    bus = EventBus()
    sub = bus.subscribe()
    sub.close()
    bus.publish("x", {})
    assert sub.drain() == ([], 0)


def test_publishing_is_thread_safe():
    bus = EventBus()
    sub = bus.subscribe()
    workers = [threading.Thread(target=lambda: [bus.publish("x", {}) for _ in range(200)]) for _ in range(4)]
    for w in workers:
        w.start()
    for w in workers:
        w.join()
    assert len(sub.drain()[0]) == 800


def _wait(sub, state):
    deadline = time.monotonic() + 5
    seen = []
    while time.monotonic() < deadline:
        seen += [e.data["state"] for e in sub.drain()[0]]
        if state in seen:
            return seen
        time.sleep(0.01)
    raise AssertionError(seen)


def test_job_runner_announces_state_changes():
    bus = EventBus()
    sub = bus.subscribe(frozenset({"job"}))
    runner = JobRunner(bus=bus)
    runner.submit("backtest", "t", {}, lambda cancel: "result")
    assert _wait(sub, "succeeded") == ["queued", "running", "succeeded"]
    runner.shutdown()


def test_a_failing_bus_never_breaks_a_job():
    class Broken:
        def publish(self, topic, data):
            raise RuntimeError("boom")

    runner = JobRunner(bus=Broken())
    job = runner.submit("backtest", "t", {}, lambda cancel: "r")
    deadline = time.monotonic() + 5
    while runner.get(job.id).state != "succeeded" and time.monotonic() < deadline:
        time.sleep(0.01)
    assert runner.get(job.id).state == "succeeded"
    runner.shutdown()


@pytest.fixture
def app_ctx(ql_home, memory_keyring):
    initialize()
    context = AppContext.open(configure_logging=False)
    yield context
    context.close()


def _token(ctx):
    return ctx.api_token().get_secret_value()


def test_websocket_requires_the_token(app_ctx):
    client = TestClient(create_app(app_ctx), base_url="http://127.0.0.1")
    with client.websocket_connect("/api/ws", headers={"host": "127.0.0.1"}) as ws:
        ws.send_json({"token": "wrong"})
        with pytest.raises(WebSocketDisconnect) as exc:
            ws.receive_json()
    assert exc.value.code == 4401


def test_websocket_refuses_a_foreign_origin(app_ctx):
    client = TestClient(create_app(app_ctx), base_url="http://127.0.0.1")
    headers = {"host": "127.0.0.1", "origin": "https://evil.example"}
    with pytest.raises(WebSocketDisconnect), client.websocket_connect("/api/ws", headers=headers) as ws:
        ws.receive_json()


def test_websocket_delivers_job_events(app_ctx):
    app = create_app(app_ctx)
    with TestClient(app, base_url="http://127.0.0.1") as client:  # noqa: SIM117
        with client.websocket_connect("/api/ws", headers={"host": "127.0.0.1"}) as ws:
            ws.send_json({"token": _token(app_ctx)})
            assert ws.receive_json()["type"] == "ready"
            app.state.jobs.submit("backtest", "t", {}, lambda cancel: "r")
            states = []
            while "succeeded" not in states:
                message = ws.receive_json()
                if message["type"] == "event":
                    assert message["topic"] == "job"
                    states.append(message["data"]["state"])
    assert "queued" not in states or states.index("queued") < states.index("succeeded")


def test_settings_hide_secrets_and_have_no_write_route(app_ctx):
    client = TestClient(create_app(app_ctx), base_url="http://127.0.0.1")
    headers = {"host": "127.0.0.1", "authorization": f"Bearer {_token(app_ctx)}"}
    assert client.get("/api/settings", headers={"host": "127.0.0.1"}).status_code == 401
    body = client.get("/api/settings", headers=headers).json()
    assert body["trading"]["mode"] == "paper"
    assert _token(app_ctx) not in str(body)
    routes = {(m, r.path) for r in client.app.routes for m in getattr(r, "methods", None) or ()}
    assert not [p for m, p in routes if p.startswith("/api/settings") and m != "GET"]
