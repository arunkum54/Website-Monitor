"""Automated tests. No public site is touched and no real webhook is called.

Two tests use *real* HTTP over loopback (a local receiver / the dashboard) to
prove the on-the-wire format. The real webhook.site demonstration is separate:
see demo_webhook.py and the README.
"""
from __future__ import annotations

import json
import threading
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from unittest.mock import Mock, patch

import pytest
import requests

import monitor
from monitor import (EVENT_DOWN, EVENT_UP, CheckResult, FailureTracker, Monitor,
                     WebhookNotifier)

A, B, C = "https://a.example", "https://b.example", "https://c.example"
SITES = [A, B, C]


# ------------------------------------------------------------------ helpers
def ok(site: str) -> CheckResult:
    return CheckResult(site, True, 200, 120, None, "2026-12-07T10:00:00Z")


def fail(site: str, error: str = "Request timed out") -> CheckResult:
    return CheckResult(site, False, None, None, error, "2026-12-07T10:00:00Z")


class ScriptedCheck:
    """Fake check function: returns a pre-scripted outcome per site, per cycle."""

    def __init__(self, script: dict[str, list[bool]]) -> None:
        self.script = {site: list(outcomes) for site, outcomes in script.items()}

    def __call__(self, url: str) -> CheckResult:
        return ok(url) if self.script[url].pop(0) else fail(url)


class FakeNotifier:
    """Records payloads instead of sending them."""

    enabled, target = True, "fake"

    def __init__(self) -> None:
        self.payloads: list[dict] = []

    def send(self, payload: dict) -> bool:
        self.payloads.append(payload)
        return True

    def events_for(self, site: str) -> list[str]:
        return [p["event"] for p in self.payloads if p["website"] == site]


def run(script: dict[str, list[bool]], notifier=None) -> tuple[Monitor, FakeNotifier]:
    """Run as many cycles as the script is long."""
    notifier = notifier or FakeNotifier()
    mon = Monitor(list(script), notifier, interval=300, check=ScriptedCheck(script))
    for _ in range(len(next(iter(script.values())))):
        mon.run_cycle()
    return mon, notifier


@pytest.fixture
def log_file(tmp_path):
    path = tmp_path / "logs" / "monitor.log"
    monitor.setup_logging(path, console=False)
    yield path
    for handler in list(monitor.log.handlers):
        monitor.log.removeHandler(handler)
        handler.close()


# ----------------------------------------- 1. healthy responses / check_site
def mock_response(status: int) -> Mock:
    return Mock(status_code=status)


@pytest.mark.parametrize("status", [200, 204, 301, 302])
def test_2xx_and_3xx_are_healthy(status):
    with patch.object(monitor.requests, "get", return_value=mock_response(status)):
        result = monitor.check_site("https://x.example")
    assert result.ok and result.http_status == status and result.error is None
    assert result.response_time_ms is not None


@pytest.mark.parametrize("status", [404, 500, 503])
def test_4xx_and_5xx_are_failures(status):
    with patch.object(monitor.requests, "get", return_value=mock_response(status)):
        result = monitor.check_site("https://x.example")
    assert not result.ok and result.http_status == status and result.error == f"HTTP {status}"


@pytest.mark.parametrize("exc, expected", [
    (requests.exceptions.ConnectTimeout("t"), "timed out"),
    (requests.exceptions.ReadTimeout("t"), "timed out"),
    (requests.exceptions.SSLError("bad cert"), "SSL"),
    (requests.exceptions.ConnectionError("Failed to resolve 'x' (Name or service not known)"), "DNS"),
    (requests.exceptions.ConnectionError("[Errno 111] Connection refused"), "refused"),
    (requests.exceptions.ConnectionError("network unreachable"), "Connection error"),
    (requests.exceptions.TooManyRedirects("loop"), "TooManyRedirects"),
])
def test_transport_errors_are_failures_with_reason(exc, expected):
    with patch.object(monitor.requests, "get", side_effect=exc):
        result = monitor.check_site("https://x.example")
    assert not result.ok and result.http_status is None and expected in result.error


def test_check_does_not_download_body():
    with patch.object(monitor.requests, "get", return_value=mock_response(200)) as get:
        monitor.check_site("https://x.example")
    assert get.call_args.kwargs["stream"] is True
    assert get.call_args.kwargs["timeout"] == monitor.CHECK_TIMEOUT


def test_all_three_default_sites_healthy_no_alerts():
    mon, notifier = run({A: [True] * 3, B: [True] * 3, C: [True] * 3})
    assert notifier.payloads == []
    assert all(s.consecutive_failures == 0 for s in mon.tracker.states.values())


# ------------------------------------------------ 2-7. failure state machine
def test_single_failure_does_not_alert():
    _, notifier = run({A: [True, False, True]})
    assert notifier.payloads == []


def test_two_consecutive_failures_send_exactly_one_down_alert():
    _, notifier = run({A: [True, False, False]})
    assert notifier.events_for(A) == [EVENT_DOWN]
    payload = notifier.payloads[0]
    assert payload["status"] == "DOWN" and payload["consecutive_failures"] == 2


def test_further_failures_do_not_repeat_down_alert():
    mon, notifier = run({A: [False] * 10})
    assert notifier.events_for(A) == [EVENT_DOWN]
    assert mon.tracker.states[A].consecutive_failures == 10


def test_recovery_sends_exactly_one_up_notification():
    _, notifier = run({A: [False, False, False, True, True, True]})
    assert notifier.events_for(A) == [EVENT_DOWN, EVENT_UP]
    up = notifier.payloads[1]
    assert up["status"] == "UP" and up["consecutive_failures"] == 0 and up["http_status"] == 200


def test_recovery_before_second_failure_sends_nothing():
    mon, notifier = run({A: [False, True, True]})
    assert notifier.payloads == []
    assert mon.tracker.states[A].consecutive_failures == 0


def test_failure_counter_resets_after_success():
    # fail, ok, fail  -> never two in a row -> no alert
    _, notifier = run({A: [False, True, False, True, False]})
    assert notifier.payloads == []


def test_site_can_go_down_again_after_recovery():
    _, notifier = run({A: [False, False, True, False, False, True]})
    assert notifier.events_for(A) == [EVENT_DOWN, EVENT_UP, EVENT_DOWN, EVENT_UP]


def test_sites_keep_independent_state():
    mon, notifier = run({
        A: [False, False, False, True],   # down, then recovers
        B: [True, False, True, True],     # one blip only
        C: [True, True, True, True],      # always healthy
    })
    assert notifier.events_for(A) == [EVENT_DOWN, EVENT_UP]
    assert notifier.events_for(B) == []
    assert notifier.events_for(C) == []
    assert mon.tracker.states[B].consecutive_failures == 0


def test_tracker_threshold_is_respected():
    tracker = FailureTracker([A], threshold=3)
    assert [tracker.record(fail(A)) for _ in range(3)] == [None, None, EVENT_DOWN]


def test_exception_in_one_check_does_not_stop_the_others():
    def flaky(url: str) -> CheckResult:
        if url == B:
            raise RuntimeError("boom")
        return ok(url)

    notifier = FakeNotifier()
    mon = Monitor(SITES, notifier, 300, check=flaky)
    mon.run_cycle()
    assert mon.tracker.states[A].last_result.ok and mon.tracker.states[C].last_result.ok
    assert mon.tracker.states[B].consecutive_failures == 1
    mon.run_cycle()
    assert notifier.events_for(B) == [EVENT_DOWN]


# ------------------------------------------------------- 8. webhook handling
def test_notifier_posts_json_with_content_type():
    notifier = WebhookNotifier("https://webhook.site/abc", sleep=lambda _: None)
    payload = monitor.build_payload(EVENT_DOWN, fail(A), 2)
    with patch.object(monitor.requests, "post", return_value=Mock(status_code=200)) as post:
        assert notifier.send(payload) is True
    assert post.call_args.kwargs["headers"]["Content-Type"] == "application/json"
    assert json.loads(post.call_args.kwargs["data"]) == payload


def test_webhook_connection_error_is_retried_then_swallowed():
    notifier = WebhookNotifier("https://webhook.site/abc", sleep=lambda _: None)
    payload = monitor.build_payload(EVENT_DOWN, fail(A), 2)
    with patch.object(monitor.requests, "post",
                      side_effect=requests.exceptions.ConnectionError("down")) as post:
        assert notifier.send(payload) is False
    assert post.call_count == monitor.WEBHOOK_ATTEMPTS


def test_webhook_http_error_returns_false():
    notifier = WebhookNotifier("https://webhook.site/abc", sleep=lambda _: None)
    payload = monitor.build_payload(EVENT_DOWN, fail(A), 2)
    with patch.object(monitor.requests, "post", return_value=Mock(status_code=500)):
        assert notifier.send(payload) is False


def test_webhook_recovers_on_second_attempt():
    notifier = WebhookNotifier("https://webhook.site/abc", sleep=lambda _: None)
    payload = monitor.build_payload(EVENT_UP, ok(A), 0)
    responses = [requests.exceptions.ConnectionError("blip"), Mock(status_code=200)]
    with patch.object(monitor.requests, "post", side_effect=responses) as post:
        assert notifier.send(payload) is True
    assert post.call_count == 2


@pytest.mark.parametrize("url", [None, "", "not a url", "ftp://x.example", "https://"])
def test_invalid_webhook_url_disables_delivery_without_posting(url):
    notifier = WebhookNotifier(url, sleep=lambda _: None)
    assert not notifier.enabled
    with patch.object(monitor.requests, "post") as post:
        assert notifier.send(monitor.build_payload(EVENT_DOWN, fail(A), 2)) is False
    post.assert_not_called()


def test_webhook_failures_do_not_crash_monitoring():
    notifier = WebhookNotifier("https://webhook.site/abc", sleep=lambda _: None)
    with patch.object(monitor.requests, "post",
                      side_effect=requests.exceptions.ConnectionError("down")):
        mon, _ = run({A: [False, False, False, True], B: [True] * 4}, notifier)
    assert mon.tracker.states[B].last_result.ok          # still monitoring everything
    assert mon.tracker.states[A].alerted is False        # recovery was processed
    assert [e["delivered"] for e in mon.events] == [False, False]


def test_payload_schema_is_consistent():
    keys = {"event", "website", "status", "timestamp", "consecutive_failures",
            "http_status", "response_time_ms", "error", "message"}
    assert set(monitor.build_payload(EVENT_DOWN, fail(A), 2)) == keys
    assert set(monitor.build_payload(EVENT_UP, ok(A), 0)) == keys


# --------------------- real HTTP over loopback: what actually goes on the wire
class _Receiver(BaseHTTPRequestHandler):
    received: list[dict] = []

    def do_POST(self) -> None:  # noqa: N802
        length = int(self.headers["Content-Length"])
        _Receiver.received.append({"content_type": self.headers["Content-Type"],
                                   "body": self.rfile.read(length)})
        self.send_response(200)
        self.send_header("Content-Length", "0")
        self.end_headers()

    def log_message(self, *args) -> None:
        pass


def test_real_http_post_carries_valid_json_and_header():
    _Receiver.received = []
    server = ThreadingHTTPServer(("127.0.0.1", 0), _Receiver)
    threading.Thread(target=server.serve_forever, daemon=True).start()
    try:
        with patch.dict("os.environ", {"NO_PROXY": "127.0.0.1", "no_proxy": "127.0.0.1"}):
            notifier = WebhookNotifier(f"http://127.0.0.1:{server.server_address[1]}/hook")
            assert notifier.send(monitor.build_payload(EVENT_DOWN, fail(A), 2)) is True
    finally:
        server.shutdown()
    assert len(_Receiver.received) == 1
    assert _Receiver.received[0]["content_type"] == "application/json"
    body = json.loads(_Receiver.received[0]["body"])
    assert body["event"] == "site_down" and body["status"] == "DOWN"


# ------------------------------------------------------------- 9. log output
def test_log_file_records_expected_events(log_file):
    notifier = WebhookNotifier("https://webhook.site/abc", sleep=lambda _: None)
    with patch.object(monitor.requests, "post", return_value=Mock(status_code=200)):
        mon = Monitor([A], notifier, 300, check=ScriptedCheck({A: [True, False, False, False, True]}))
        mon.stop_event.set()                 # run_forever logs start/stop without looping
        mon.run_forever()
        for _ in range(5):
            mon.run_cycle()
    for handler in monitor.log.handlers:
        handler.flush()
    text = log_file.read_text(encoding="utf-8")
    assert "Monitor started" in text and "Monitor stopped" in text
    assert text.count("CHECK site=https://a.example result=OK") == 2
    assert text.count("result=FAIL") == 3
    assert "consecutive_failures=2" in text and "response_time_ms=120" in text
    assert text.count("ALERT site_down") == 1 and text.count("ALERT site_recovered") == 1
    assert text.count("Webhook delivered") == 2
    assert "| ERROR" in text and "| WARNING" in text and "| INFO" in text
    assert "webhook.site/abc" not in text      # secret path never logged


def test_log_records_webhook_failure(log_file):
    notifier = WebhookNotifier("https://webhook.site/abc", sleep=lambda _: None)
    with patch.object(monitor.requests, "post", side_effect=requests.exceptions.ConnectionError("x")):
        run({A: [False, False]}, notifier)
    text = log_file.read_text(encoding="utf-8")
    assert "Webhook attempt 1/3 failed" in text and "Webhook delivery FAILED" in text


def test_run_forever_survives_cycle_exception(log_file):
    mon = Monitor([A], FakeNotifier(), 300, check=ok)
    calls = {"n": 0}

    def explode() -> None:
        calls["n"] += 1
        mon.stop_event.set()
        raise RuntimeError("boom")

    mon.run_cycle = explode  # type: ignore[method-assign]
    mon.run_forever()
    assert calls["n"] == 1
    assert "Unexpected error during check cycle" in log_file.read_text(encoding="utf-8")


# ------------------------------------------------------------- configuration
def test_interval_defaults_to_five_minutes_and_is_configurable(monkeypatch):
    monkeypatch.delenv("CHECK_INTERVAL_SECONDS", raising=False)
    assert monitor.read_interval() == 300
    monkeypatch.setenv("CHECK_INTERVAL_SECONDS", "60")
    assert monitor.read_interval() == 60
    for bad in ("0", "-5", "abc"):
        monkeypatch.setenv("CHECK_INTERVAL_SECONDS", bad)
        with pytest.raises(ValueError):
            monitor.read_interval()


def test_default_sites_are_exactly_three_https(monkeypatch):
    monkeypatch.delenv("MONITOR_SITES", raising=False)
    sites = monitor.read_sites()
    assert len(sites) == 3 and all(s.startswith("https://") for s in sites)


# --------------------------------------------------------- dashboard backend
def test_dashboard_serves_page_and_status_json():
    mon, _ = run({A: [False, False], B: [True, True]})
    server = monitor.start_dashboard(mon, 0)
    try:
        base = f"http://127.0.0.1:{server.server_address[1]}"
        with requests.Session() as session:
            session.trust_env = False
            page = session.get(base + "/", timeout=5)
            data = session.get(base + "/api/status", timeout=5).json()
            missing = session.get(base + "/nope", timeout=5)
    finally:
        server.shutdown()
    assert page.status_code == 200 and "<title>Site status</title>" in page.text
    assert missing.status_code == 404
    by_url = {s["url"]: s for s in data["sites"]}
    assert by_url[A]["status"] == "DOWN" and by_url[B]["status"] == "UP"
    assert data["events"][0]["event"] == "site_down"

