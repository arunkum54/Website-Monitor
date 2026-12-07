"""Real webhook demonstration (not a mock).

Starts a tiny local "website" that this script switches between healthy and
failing, then drives the real Monitor against it and POSTs the real alerts to
WEBHOOK_URL (your webhook.site URL). It runs check cycles back to back, so the
production 5-minute interval is untouched and nothing public is taken down.

Expected result at webhook.site: exactly two requests, site_down then site_recovered.

Run:  python demo_webhook.py
"""
from __future__ import annotations

import os
import sys
import threading
import time
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path

from dotenv import load_dotenv

import monitor

PAUSE_SECONDS = 1.5   # so webhook.site lists the requests in a clear order

# (description, should the local site be healthy during this check?)
SCENARIO = [
    ("Check 1: site healthy                      -> no alert", True),
    ("Check 2: site fails (1st failure)          -> no alert", False),
    ("Check 3: site fails (2nd in a row)         -> DOWN alert sent", False),
    ("Check 4: site still failing                -> no duplicate alert", False),
    ("Check 5: site healthy again                -> RECOVERY alert sent", True),
]


class LocalSite(BaseHTTPRequestHandler):
    """Local test website whose health is toggled by the demo."""

    healthy = True

    def do_GET(self) -> None:  # noqa: N802 - http.server API
        self.send_response(200 if LocalSite.healthy else 503)
        self.send_header("Content-Length", "2")
        self.end_headers()
        self.wfile.write(b"ok")

    def log_message(self, *args: object) -> None:
        pass


def main() -> int:
    """Run the scripted failure/recovery scenario against the real webhook."""
    load_dotenv()
    webhook_url = os.getenv("WEBHOOK_URL")
    if not monitor.is_valid_webhook_url(webhook_url):
        print("WEBHOOK_URL is missing or invalid. Copy .env.example to .env and paste "
              "your https://webhook.site/<uuid> URL.", file=sys.stderr)
        return 2
    os.environ.setdefault("NO_PROXY", "127.0.0.1")   # the local site must not go via a proxy

    server = ThreadingHTTPServer(("127.0.0.1", 0), LocalSite)
    threading.Thread(target=server.serve_forever, daemon=True).start()
    site = f"http://127.0.0.1:{server.server_address[1]}/health"

    monitor.setup_logging(Path(__file__).resolve().parent / "logs" / "demo.log")
    mon = monitor.Monitor([site], monitor.WebhookNotifier(webhook_url), monitor.DEFAULT_INTERVAL_SECONDS)
    print(f"Demo site: {site}\nWebhook:   {mon.notifier.target}\n")
    try:
        for description, healthy in SCENARIO:
            LocalSite.healthy = healthy
            print(description)
            mon.run_cycle()
            time.sleep(PAUSE_SECONDS)
    finally:
        server.shutdown()

    delivered = [e for e in mon.events if e["delivered"]]
    print(f"\nAlerts delivered: {len(delivered)} of {len(mon.events)} (expected 2 of 2).")
    print("Now open your webhook.site page: you should see two POST requests.")
    return 0 if len(delivered) == len(mon.events) == 2 else 1


if __name__ == "__main__":
    raise SystemExit(main())
