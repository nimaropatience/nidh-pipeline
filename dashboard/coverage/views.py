"""The one page of the dashboard.

1. Read who is looking (user) and which district they want from the URL.
2. Ask the read API for the data, sending that user's mock API key.
3. If api-1 does not answer, try api-2.
4. Put the answer into the HTML template.
"""
import requests
from django.conf import settings
from django.shortcuts import render
import os
from pathlib import Path
import math

PROMETHEUS_URL = os.environ.get("PROMETHEUS_URL", "http://prometheus:9090")
RESULTS_DIR = Path(os.environ.get("RESULTS_DIR", "/results"))


def metric_value(query, fallback="No data"):
    """Read one instant value from Prometheus without breaking the coverage page."""
    try:
        response = requests.get(
            f"{PROMETHEUS_URL}/api/v1/query",
            params={"query": query},
            timeout=2,
        )
        response.raise_for_status()
        results = response.json().get("data", {}).get("result", [])
        if not results:
            return fallback
        value = float(results[0]["value"][1])
        return value if math.isfinite(value) else fallback
    except (requests.RequestException, KeyError, TypeError, ValueError):
        return fallback


def dashboard_metrics():
    """Return current-run log counts and live operational metrics."""
    raw = {
        "run_sent": log_line_count("sent.log"),
        "run_acked": log_line_count("ack.log"),
        "ack_rate": metric_value("sum(rate(nidh_records_acked_total[5m]))", 0),
        "lag": metric_value("sum(nidh_consumer_lag)", 0),
        "write_p95": metric_value(
            '1000 * histogram_quantile(0.95, sum by (le) '
            '(rate(nidh_api_request_seconds_bucket[5m])))', 0
        ),
        "fridge_alerts": metric_value("sum(increase(nidh_fridge_alerts_total[1h]))", 0),
        "apis_up": metric_value('sum(up{job="nidh-services",instance=~"api-.*"})', 0),
    }
    for key in ("ack_rate", "lag", "write_p95", "fridge_alerts", "apis_up"):
        if isinstance(raw[key], float):
            raw[key] = f"{raw[key]:.1f}"
    return raw


def log_line_count(filename):
    """Count current experiment records from the results folder mounted read-only."""
    try:
        with (RESULTS_DIR / filename).open("r", encoding="utf-8") as log_file:
            return sum(1 for line in log_file if line.strip())
    except OSError:
        return 0

# mock users from schema.sql (not real keys)
USERS = {
    "officer_d001": "mock-officer-d001",
    "officer_d002": "mock-officer-d002",
    "analyst_1": "mock-analyst-1",
    "public": None,               # no key, only national totals
}

# a district officer's own district (same as the users table in schema.sql)
OWN_DISTRICT = {"officer_d001": "D001", "officer_d002": "D002"}


def call_api(path, params, key):
    """Try each API instance in turn. Returns (status, json, which_api)."""
    headers = {"X-API-Key": key} if key else {}
    last_error = None
    for base in settings.API_URLS:
        try:
            r = requests.get(base + path, params=params, headers=headers, timeout=3)
            return r.status_code, r.json(), base
        except requests.RequestException as e:
            last_error = e            # this instance is down, try the next one
    return None, {"error": f"no API instance answered ({last_error})"}, None


def index(request):
    user = request.GET.get("user", "officer_d001")
    if user not in USERS:
        user = "officer_d001"
    district = request.GET.get("district", "").strip().upper()
    if user in OWN_DISTRICT and not district:
        district = OWN_DISTRICT[user]     # officers open on their own district

    rows, info = [], {}
    if user == "public":
        status, data, api = call_api("/v1/public/summary", {}, None)
        if status == 200:
            rows = [{"district": "National", **r} for r in data["national"]]
            info = data
    else:
        params = {"district": district} if district else {}
        status, data, api = call_api("/v1/coverage", params, USERS[user])
        if status == 200:
            info = data
            if district:
                rows = [{"district": district, **r} for r in data["coverage"]]
            else:
                # national analyst: follow the cursor until all pages are read
                pages = 0
                while True:
                    for d, items in data["coverage"].items():
                        rows += [{"district": d, **r} for r in items]
                    pages += 1
                    if not data.get("next_cursor") or pages >= 50:
                        break
                    status, data, api = call_api("/v1/coverage",
                                                 {"cursor": data["next_cursor"]}, USERS[user])
                    if status != 200:
                        break

    total = sum(r["doses_given"] for r in rows)
    districts = {r["district"] for r in rows if r["district"] != "National"}
    district_count = info.get("district_count", len(districts))
    return render(request, "coverage/index.html", {
        "users": USERS.keys(), "user": user, "district": district,
        "status": status, "error": data.get("error") if status != 200 else None,
        "rows": rows, "total": total, "api": api,
        "source": info.get("source"), "served_at": info.get("served_at"),
        "metrics": dashboard_metrics(), "district_count": district_count,
        "vaccine_record_count": total,
    })
