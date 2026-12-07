# Website Monitor

A small Python script that checks three public websites every 5 minutes, sends a JSON alert to a webhook when a site fails two checks in a row, sends one "back up" message when it recovers, and writes a log file. A read-only status page runs on localhost while it works.

## Features

- Checks three HTTPS sites (Google, Wikipedia, GitHub) every 300 seconds. Checks run in parallel, and one site failing never blocks the others.
- Healthy means HTTP 2xx or 3xx. HTTP 4xx/5xx, DNS errors, refused connections, timeouts and TLS errors count as failed checks.
- Per-site failure tracking: one `site_down` alert after two consecutive failures, no repeats, one `site_recovered` alert afterwards.
- Webhook POSTs with `Content-Type: application/json`, three attempts with back-off, and failures that never stop monitoring.
- Rotating UTC log file (`logs/monitor.log`) using Python's `logging` module.
- Local status page at `http://127.0.0.1:8080`, responsive from phone to desktop, with light and dark themes.
- Ctrl+C or SIGTERM stops it cleanly.

## Technology

Python 3.10+, `requests`, `python-dotenv`, and the standard library (`logging`, `http.server`, `threading`). Tests use `pytest`.

## Prerequisites

Python 3.10 or newer and internet access. No account is needed for webhook.site.

## Project structure

```
website-monitor/
├── monitor.py            # the monitor (checks, state, webhook, logging, dashboard server)
├── demo_webhook.py       # real-webhook demonstration (controlled failure, no public site touched)
├── frontend/index.html   # status page served by monitor.py
├── tests/test_monitor.py # automated tests (mocked HTTP and webhook)
├── requirements.txt      # runtime dependencies
├── requirements-dev.txt  # + pytest
├── .env.example          # configuration template
├── logs/                 # monitor.log and demo.log are written here
└── screenshots/          # put your webhook.site screenshot here
```

## Installation

```bash
python -m venv .venv
# macOS/Linux:  source .venv/bin/activate
# Windows:      .venv\Scripts\activate
pip install -r requirements.txt
```

## Webhook URL configuration

1. Open <https://webhook.site>. A unique URL ("Your unique URL") is generated for you automatically.
2. Copy it and keep the page open.
3. Copy `.env.example` to `.env` and set `WEBHOOK_URL=` to that URL.

`.env` is git-ignored, so the URL is never committed or hardcoded. If `WEBHOOK_URL` is missing or invalid, the monitor still runs but only logs a warning that alerts are not delivered.

| Variable | Default | Meaning |
|---|---|---|
| `WEBHOOK_URL` | none | Where alerts are POSTed |
| `CHECK_INTERVAL_SECONDS` | `300` | Seconds between check cycles |
| `DASHBOARD_PORT` | `8080` | Local status page port (`--no-dashboard` disables it) |
| `LOG_FILE` | `logs/monitor.log` | Log file path |
| `MONITOR_SITES` | the three defaults | Comma-separated URLs, if you want to change them |

## Running

```bash
python monitor.py            # runs until Ctrl+C
python monitor.py --once     # one check cycle, then exit
```

## How it works

**Five-minute cycle.** Each cycle checks all three sites at once, updates state, sends any alerts, then sleeps for the rest of the interval. Time spent checking is subtracted, so cycles start 300 seconds apart rather than drifting.

**Two-consecutive-failure rule.** Each site has its own counter. A failed check adds one, a successful check resets it to zero. When the counter reaches 2, one `site_down` alert is sent and the site is marked as alerted. Later failures raise the counter but send nothing more.

**Recovery.** The first successful check after a `site_down` alert sends one `site_recovered` message and clears the alert. A site that recovers before reaching two failures sends nothing at all.

**Payload** (identical keys for both events):

```json
{
  "event": "site_down",
  "website": "https://www.example.com",
  "status": "DOWN",
  "timestamp": "2026-12-07T10:00:00Z",
  "consecutive_failures": 2,
  "http_status": null,
  "response_time_ms": null,
  "error": "Request timed out",
  "message": "https://www.example.com is DOWN after 2 consecutive failed checks: Request timed out"
}
```

`site_recovered` has `"status": "UP"`, `"consecutive_failures": 0`, `"error": null` and the HTTP status and response time of the successful check.

**Reachable is not the same as healthy.** This monitor only proves that a site answers an HTTP request with a non-error status. A page can return 200 while login, search or the database behind it is broken. Real application health needs deeper checks, such as testing a `/health` endpoint, checking response content, or running a synthetic transaction.

## Logging

`logs/monitor.log` (rotates at 1 MB, three backups) holds start and stop, every check with status, response time and failure count, DOWN and recovery alerts, webhook success and failure, and unexpected exceptions. Timestamps are UTC. The webhook URL itself is never logged, only its host.

## Automated tests

```bash
pip install -r requirements-dev.txt
python -m pytest -q
```

The tests mock HTTP checks and the webhook, so no public site is taken down and nothing is sent to webhook.site. They cover healthy sites, one failure with no alert, two failures with one alert, no duplicates, one recovery message, recovery before the second failure, independent state per site, webhook failures not crashing the loop, and log contents. Two tests use real HTTP over loopback to check the JSON body and header.

## Real webhook demonstration

`demo_webhook.py` makes real HTTP POSTs to your webhook.site URL. It starts a local test website, switches it between healthy and failing, and runs five check cycles back to back. The 5-minute interval is untouched and no public site is affected.

1. Open <https://webhook.site> and copy your unique URL.
2. Put it in `.env` as `WEBHOOK_URL`.
3. Run `python demo_webhook.py`.
4. Switch to the webhook.site tab. Two requests should appear on the left: `site_down` first, then `site_recovered`.
5. Click each request and confirm: method `POST`, header `Content-Type: application/json`, and a body that is the JSON above.

The script prints `Alerts delivered: 2 of 2` when both arrived, and writes `logs/demo.log`.

## Screenshot evidence

You must capture this yourself, because it has to show your own webhook.site page.

1. After step 4 above, click the `site_down` request so its JSON body is visible.
2. Take a screenshot showing the request list, the `POST` method, the `Content-Type` header and the JSON body. Optionally take a second one for `site_recovered`.
3. Save it as `screenshots/webhook-site-down.png` (and `webhook-site-recovered.png`).

## Known limitations

- Webhook delivery is attempted three times. If all fail, the alert is logged as failed but not queued for later, and the site is still treated as alerted, so there is no repeat DOWN message.
- Alert state is in memory. Restarting the monitor resets all counters, and a site that was DOWN at restart will alert again after two more failures.
- Webhook retries run inside the check cycle, so a long webhook outage can delay the next cycle by a few seconds.
- The monitor checks from one machine. A local network outage looks like every site failing at once.
- The status page has no authentication. It binds to `127.0.0.1` only.
