"""Website availability monitor.

Checks a set of websites on a fixed interval. When a site fails two checks in
a row it posts one JSON "site_down" message to a webhook; when that site
recovers it posts one "site_recovered" message. Everything is logged to a file,
and a small read-only dashboard is served on localhost.

Run:  python monitor.py        (see README.md for configuration)
"""
from __future__ import annotations

import argparse
import json
import logging
import os
import signal
import threading
import time
from collections import deque
from concurrent.futures import ThreadPoolExecutor
from dataclasses import dataclass, field
from datetime import datetime, timedelta, timezone
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from logging.handlers import RotatingFileHandler
from pathlib import Path
from typing import Callable, Optional
from urllib.parse import urlparse

import requests
from dotenv import load_dotenv

# --------------------------------------------------------------------------
# Constants (everything an operator may want to change is an env variable)
# --------------------------------------------------------------------------
DEFAULT_SITES = (
    "https://www.google.com",
    "https://www.wikipedia.org",
    "https://www.github.com",
)
DEFAULT_INTERVAL_SECONDS = 300      # 5 minutes
FAILURE_THRESHOLD = 2               # consecutive failures before a DOWN alert
CHECK_TIMEOUT = (5, 10)             # (connect, read) seconds
WEBHOOK_TIMEOUT = (5, 10)
WEBHOOK_ATTEMPTS = 3
WEBHOOK_BACKOFF_SECONDS = 2.0       # waits 2s, then 4s between attempts
HISTORY_LENGTH = 30                 # checks kept per site for the dashboard
EVENT_HISTORY = 20                  # alerts kept for the dashboard
USER_AGENT = "website-monitor/1.0"

BASE_DIR = Path(__file__).resolve().parent
DEFAULT_LOG_FILE = BASE_DIR / "logs" / "monitor.log"
FRONTEND_DIR = BASE_DIR / "frontend"

EVENT_DOWN = "site_down"
EVENT_UP = "site_recovered"

log = logging.getLogger("monitor")


# --------------------------------------------------------------------------
# Small helpers
# --------------------------------------------------------------------------
def utc_now() -> datetime:
    """Return the current time as a timezone-aware UTC datetime."""
    return datetime.now(timezone.utc)


def iso(moment: datetime) -> str:
    """Format a datetime as an ISO-8601 UTC string, e.g. 2026-12-07T10:00:00Z."""
    return moment.astimezone(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")


def setup_logging(log_file: Path, console: bool = True) -> None:
    """Configure the 'monitor' logger: rotating UTC-stamped file + optional console."""
    log_file.parent.mkdir(parents=True, exist_ok=True)
    formatter = logging.Formatter(
        "%(asctime)sZ | %(levelname)-7s | %(message)s", "%Y-%m-%dT%H:%M:%S"
    )
    formatter.converter = time.gmtime
    for handler in list(log.handlers):
        log.removeHandler(handler)
        handler.close()
    handlers: list[logging.Handler] = [
        RotatingFileHandler(log_file, maxBytes=1_000_000, backupCount=3, encoding="utf-8")
    ]
    if console:
        handlers.append(logging.StreamHandler())
    for handler in handlers:
        handler.setFormatter(formatter)
        log.addHandler(handler)
    log.setLevel(logging.INFO)
    log.propagate = False


# --------------------------------------------------------------------------
# Checking
# --------------------------------------------------------------------------
@dataclass(frozen=True)
class CheckResult:
    """Outcome of a single availability check."""

    website: str
    ok: bool
    http_status: Optional[int]
    response_time_ms: Optional[int]
    error: Optional[str]
    checked_at: str


def describe_error(exc: Exception) -> str:
    """Turn a requests exception into a short, human-readable failure reason."""
    # Order matters: SSLError and Timeout are both subclasses of ConnectionError.
    if isinstance(exc, requests.exceptions.SSLError):
        return "SSL error: certificate or handshake failed"
    if isinstance(exc, requests.exceptions.Timeout):
        return "Request timed out"
    if isinstance(exc, requests.exceptions.ConnectionError):
        text = str(exc).lower()
        if any(m in text for m in ("name or service not known", "getaddrinfo",
                                   "name resolution", "failed to resolve",
                                   "nodename nor servname")):
            return "DNS resolution failed"
        if "refused" in text:
            return "Connection refused"
        return "Connection error"
    return f"{type(exc).__name__}: {exc}"


def check_site(url: str) -> CheckResult:
    """Request ``url`` once and classify it.

    Status < 400 (2xx/3xx) is healthy. 4xx/5xx and every transport failure
    (DNS, refused, timeout, TLS...) is a failed check. The body is never
    downloaded (``stream=True``): we only need the status line and headers.
    """
    started = time.perf_counter()
    http_status: Optional[int] = None
    error: Optional[str] = None
    try:
        response = requests.get(url, timeout=CHECK_TIMEOUT, stream=True,
                                headers={"User-Agent": USER_AGENT})
        try:
            http_status = response.status_code
        finally:
            response.close()
        if http_status >= 400:
            error = f"HTTP {http_status}"
    except requests.RequestException as exc:
        error = describe_error(exc)
    elapsed_ms = round((time.perf_counter() - started) * 1000)
    return CheckResult(
        website=url,
        ok=error is None,
        http_status=http_status,
        response_time_ms=elapsed_ms if http_status is not None else None,
        error=error,
        checked_at=iso(utc_now()),
    )


# --------------------------------------------------------------------------
# State management
# --------------------------------------------------------------------------
@dataclass
class SiteState:
    """Per-website state. Each website owns exactly one instance."""

    consecutive_failures: int = 0
    alerted: bool = False                    # True while a DOWN alert is outstanding
    last_result: Optional[CheckResult] = None
    history: deque = field(default_factory=lambda: deque(maxlen=HISTORY_LENGTH))


class FailureTracker:
    """Tracks consecutive failures per website and decides when to alert."""

    def __init__(self, websites: list[str], threshold: int = FAILURE_THRESHOLD) -> None:
        self.threshold = threshold
        self.states: dict[str, SiteState] = {site: SiteState() for site in websites}

    def record(self, result: CheckResult) -> Optional[str]:
        """Apply one result; return EVENT_DOWN, EVENT_UP or None.

        * DOWN is returned once, on the check that reaches the threshold.
        * UP is returned only if a DOWN alert was previously raised.
        """
        state = self.states[result.website]
        state.last_result = result
        state.history.append({"ok": result.ok, "ms": result.response_time_ms})
        if result.ok:
            recovered = state.alerted
            state.consecutive_failures = 0
            state.alerted = False
            return EVENT_UP if recovered else None
        state.consecutive_failures += 1
        if state.consecutive_failures >= self.threshold and not state.alerted:
            state.alerted = True
            return EVENT_DOWN
        return None


# --------------------------------------------------------------------------
# Webhook notification
# --------------------------------------------------------------------------
def is_valid_webhook_url(url: Optional[str]) -> bool:
    """True if ``url`` is an absolute http(s) URL."""
    if not url:
        return False
    parsed = urlparse(url)
    return parsed.scheme in ("http", "https") and bool(parsed.netloc)


def build_payload(event: str, result: CheckResult, consecutive_failures: int) -> dict:
    """Build the JSON document sent to the webhook."""
    down = event == EVENT_DOWN
    if down:
        message = (f"{result.website} is DOWN after {consecutive_failures} "
                   f"consecutive failed checks: {result.error}")
    else:
        message = f"{result.website} has recovered and is UP"
    return {
        "event": event,
        "website": result.website,
        "status": "DOWN" if down else "UP",
        "timestamp": result.checked_at,
        "consecutive_failures": consecutive_failures,
        "http_status": result.http_status,
        "response_time_ms": result.response_time_ms,
        "error": result.error,
        "message": message,
    }


class WebhookNotifier:
    """Posts JSON to a webhook with a few retries. Never raises."""

    def __init__(self, url: Optional[str], sleep: Callable[[float], None] = time.sleep) -> None:
        self.url = url
        self._sleep = sleep
        self.enabled = is_valid_webhook_url(url)
        # Only the host is logged: webhook URLs are effectively secrets.
        self.target = urlparse(url).netloc if self.enabled else "not configured"

    def send(self, payload: dict) -> bool:
        """POST ``payload`` as JSON. Return True on a 2xx response."""
        if not self.enabled:
            log.warning("Webhook not delivered (WEBHOOK_URL missing or invalid): event=%s site=%s",
                        payload["event"], payload["website"])
            return False
        body = json.dumps(payload)
        for attempt in range(1, WEBHOOK_ATTEMPTS + 1):
            try:
                response = requests.post(self.url, data=body, timeout=WEBHOOK_TIMEOUT,
                                         headers={"Content-Type": "application/json"})
                if response.status_code < 300:
                    log.info("Webhook delivered: event=%s site=%s http_status=%s attempt=%d",
                             payload["event"], payload["website"], response.status_code, attempt)
                    return True
                reason = f"HTTP {response.status_code}"
            except requests.RequestException as exc:
                reason = describe_error(exc)
            log.warning("Webhook attempt %d/%d failed: event=%s site=%s reason=%s",
                        attempt, WEBHOOK_ATTEMPTS, payload["event"], payload["website"], reason)
            if attempt < WEBHOOK_ATTEMPTS:
                self._sleep(WEBHOOK_BACKOFF_SECONDS * attempt)
        log.error("Webhook delivery FAILED after %d attempts: event=%s site=%s",
                  WEBHOOK_ATTEMPTS, payload["event"], payload["website"])
        return False


# --------------------------------------------------------------------------
# Monitor loop
# --------------------------------------------------------------------------
class Monitor:
    """Runs checks, feeds the tracker, and sends alerts."""

    def __init__(self, websites: list[str], notifier: WebhookNotifier, interval: int,
                 threshold: int = FAILURE_THRESHOLD,
                 check: Callable[[str], CheckResult] = check_site) -> None:
        self.websites = list(websites)
        self.notifier = notifier
        self.interval = interval
        self.check = check
        self.tracker = FailureTracker(self.websites, threshold)
        self.events: deque = deque(maxlen=EVENT_HISTORY)
        self.next_check_at: Optional[datetime] = None
        self.stop_event = threading.Event()
        self._lock = threading.Lock()

    def _safe_check(self, url: str) -> CheckResult:
        """Run one check; an unexpected exception becomes a failed check."""
        try:
            return self.check(url)
        except Exception as exc:  # noqa: BLE001 - one site must never stop the others
            log.exception("Unexpected error while checking %s", url)
            return CheckResult(url, False, None, None,
                               f"Unexpected error: {type(exc).__name__}", iso(utc_now()))

    def run_cycle(self) -> None:
        """Check every website (concurrently), then update state and alert."""
        with ThreadPoolExecutor(max_workers=len(self.websites)) as pool:
            results = list(pool.map(self._safe_check, self.websites))
        for result in results:
            self._handle_result(result)

    def _handle_result(self, result: CheckResult) -> None:
        with self._lock:
            event = self.tracker.record(result)
            failures = self.tracker.states[result.website].consecutive_failures
        if result.ok:
            log.info("CHECK site=%s result=OK http_status=%s response_time_ms=%s consecutive_failures=%d",
                     result.website, result.http_status, result.response_time_ms, failures)
        else:
            log.warning("CHECK site=%s result=FAIL http_status=%s response_time_ms=%s error=%r consecutive_failures=%d",
                        result.website, result.http_status, result.response_time_ms,
                        result.error, failures)
        if event is None:
            return
        if event == EVENT_DOWN:
            log.error("ALERT site_down site=%s consecutive_failures=%d error=%r",
                      result.website, failures, result.error)
        else:
            log.info("ALERT site_recovered site=%s http_status=%s", result.website, result.http_status)
        payload = build_payload(event, result, failures)
        delivered = self.notifier.send(payload)
        with self._lock:
            self.events.appendleft({"timestamp": payload["timestamp"], "event": event,
                                    "website": result.website, "message": payload["message"],
                                    "delivered": delivered})

    def run_forever(self) -> None:
        """Run cycles until ``stop_event`` is set (Ctrl+C / SIGTERM)."""
        log.info("Monitor started: sites=%d interval=%ss threshold=%d webhook=%s",
                 len(self.websites), self.interval, self.tracker.threshold, self.notifier.target)
        while not self.stop_event.is_set():
            started = time.monotonic()
            try:
                self.run_cycle()
            except Exception:  # noqa: BLE001 - the loop must survive anything
                log.exception("Unexpected error during check cycle")
            remaining = max(0.0, self.interval - (time.monotonic() - started))
            self.next_check_at = utc_now() + timedelta(seconds=remaining)
            # Sleep in 1s slices so Ctrl+C is honoured promptly on every OS.
            deadline = time.monotonic() + remaining
            while not self.stop_event.is_set() and time.monotonic() < deadline:
                self.stop_event.wait(min(1.0, max(0.0, deadline - time.monotonic())))
        log.info("Monitor stopped")

    def snapshot(self) -> dict:
        """Return a JSON-serialisable view of current state for the dashboard."""
        with self._lock:
            sites = []
            for url, state in self.tracker.states.items():
                last = state.last_result
                if last is None:
                    status = "PENDING"
                elif state.alerted:
                    status = "DOWN"
                elif state.consecutive_failures > 0:
                    status = "WARNING"
                else:
                    status = "UP"
                sites.append({
                    "url": url, "status": status,
                    "consecutive_failures": state.consecutive_failures,
                    "http_status": last.http_status if last else None,
                    "response_time_ms": last.response_time_ms if last else None,
                    "error": last.error if last else None,
                    "last_checked": last.checked_at if last else None,
                    "history": list(state.history),
                })
            return {
                "generated_at": iso(utc_now()),
                "interval_seconds": self.interval,
                "failure_threshold": self.tracker.threshold,
                "next_check_at": iso(self.next_check_at) if self.next_check_at else None,
                "webhook_configured": self.notifier.enabled,
                "sites": sites,
                "events": list(self.events),
            }


# --------------------------------------------------------------------------
# Dashboard (read-only, localhost only, standard library)
# --------------------------------------------------------------------------
def start_dashboard(monitor: Monitor, port: int) -> ThreadingHTTPServer:
    """Serve frontend/index.html and /api/status on 127.0.0.1:``port`` (0 = any free port)."""

    class Handler(BaseHTTPRequestHandler):
        def do_GET(self) -> None:  # noqa: N802 - http.server API
            path = urlparse(self.path).path
            try:
                if path == "/api/status":
                    body, content_type, code = json.dumps(monitor.snapshot()).encode(), "application/json", 200
                elif path in ("/", "/index.html"):
                    body, content_type, code = (FRONTEND_DIR / "index.html").read_bytes(), "text/html; charset=utf-8", 200
                else:
                    body, content_type, code = b"Not found", "text/plain", 404
            except OSError:
                body, content_type, code = b"Dashboard file missing", "text/plain", 500
            self.send_response(code)
            self.send_header("Content-Type", content_type)
            self.send_header("Content-Length", str(len(body)))
            self.send_header("Cache-Control", "no-store")
            self.end_headers()
            self.wfile.write(body)

        def log_message(self, *args: object) -> None:  # keep the console clean
            pass

    server = ThreadingHTTPServer(("127.0.0.1", port), Handler)
    threading.Thread(target=server.serve_forever, daemon=True).start()
    return server


# --------------------------------------------------------------------------
# Entry point
# --------------------------------------------------------------------------
def read_interval() -> int:
    """Read CHECK_INTERVAL_SECONDS (default 300). Raises ValueError if invalid."""
    raw = os.getenv("CHECK_INTERVAL_SECONDS", str(DEFAULT_INTERVAL_SECONDS))
    interval = int(raw)
    if interval < 1:
        raise ValueError("CHECK_INTERVAL_SECONDS must be a positive integer")
    return interval


def read_sites() -> list[str]:
    """Read MONITOR_SITES (comma separated) or fall back to the three defaults."""
    raw = os.getenv("MONITOR_SITES", "")
    sites = [s.strip() for s in raw.split(",") if s.strip()]
    return sites or list(DEFAULT_SITES)


def main(argv: Optional[list[str]] = None) -> int:
    """Parse options, start the dashboard and run the monitor until stopped."""
    parser = argparse.ArgumentParser(description="Website availability monitor")
    parser.add_argument("--once", action="store_true", help="run a single check cycle and exit")
    parser.add_argument("--no-dashboard", action="store_true", help="do not start the local dashboard")
    args = parser.parse_args(argv)

    load_dotenv()
    setup_logging(Path(os.getenv("LOG_FILE", str(DEFAULT_LOG_FILE))))
    try:
        interval = read_interval()
        dashboard_port = int(os.getenv("DASHBOARD_PORT", "8080"))
    except ValueError as exc:
        log.error("Invalid configuration: %s", exc)
        return 2

    notifier = WebhookNotifier(os.getenv("WEBHOOK_URL"))
    if not notifier.enabled:
        log.warning("WEBHOOK_URL is missing or invalid: alerts will be logged but NOT delivered")
    monitor = Monitor(read_sites(), notifier, interval)

    if args.once:
        monitor.run_cycle()
        return 0

    for sig in (signal.SIGINT, signal.SIGTERM):
        signal.signal(sig, lambda *_: monitor.stop_event.set())
    if not args.no_dashboard:
        try:
            server = start_dashboard(monitor, dashboard_port)
            log.info("Dashboard available at http://127.0.0.1:%d", server.server_address[1])
        except OSError as exc:
            log.warning("Dashboard not started (port %d): %s", dashboard_port, exc)
    monitor.run_forever()
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
