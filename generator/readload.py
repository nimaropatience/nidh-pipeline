"""E3 concurrent users: many dashboard users reading at the same time (Annex A3).

200 virtual users (national 20,500 viewers and analysts divided by 100) for 10 minutes.
Each user loops: wait 1 to 3 s (reading the page), then send one request:
  70% hot summary   GET /v1/public/summary                    (public page, cached 60 s)
  30% drill down    GET /v1/coverage?district=Dxxx (analyst)   (district is the finest level my
                                                                 read API has, every call is audited)
Requests alternate between api-1 and api-2. Run it while E1 ingestion is running in another window.

Run:  docker compose run --rm --entrypoint python generator -m generator.readload
      (options: --users 200 --duration 600)
Writes results/readload.log (one line per request) and results/summary_readload_<time>.txt
"""
import argparse
import itertools
import os
import random
import statistics
import threading
import time
from datetime import datetime, timezone

import requests

RESULTS = os.getenv("RESULTS_DIR", "/results")
API_URLS = os.getenv("API_URLS", "http://api-1:8000,http://api-2:8000").split(",")
READ_URLS = os.getenv("READ_URLS", "").split(",") if os.getenv("READ_URLS") else None
ANALYST_KEY = os.getenv("ANALYST_KEY", "mock-analyst-1")       # mock key from schema.sql

lock = threading.Lock()
apis = itertools.cycle(API_URLS)
results = {"summary": [], "district": []}                     # latencies in ms of 200 answers
errors = {"summary": 0, "district": 0}
lines = []


def pct(values, p):
    if not values:
        return 0
    values = sorted(values)
    return values[min(len(values) - 1, int(round(p / 100 * (len(values) - 1))))]


def user(stop_at):
    s = requests.Session()
    while time.time() < stop_at:
        time.sleep(random.uniform(1, 3))                      # think time
        with lock:
            base = next(apis)
        if random.random() < 0.70:
            kind, url, headers = "summary", base + "/v1/public/summary", {}
        else:
            kind = "district"
            url = base + "/v1/coverage?district=D%03d" % random.randint(1, 150)
            headers = {"X-API-Key": ANALYST_KEY}
        started = time.perf_counter()
        try:
            status = s.get(url, headers=headers, timeout=10).status_code
        except requests.RequestException:
            status = 0
        ms = (time.perf_counter() - started) * 1000
        with lock:
            if status == 200:
                results[kind].append(ms)
            else:
                errors[kind] += 1
            lines.append(f"{datetime.now(timezone.utc).isoformat()},{kind},{status},{ms:.1f},{base}\n")


def main():
    ap = argparse.ArgumentParser(description="E3 read load")
    ap.add_argument("--users", type=int, default=200)
    ap.add_argument("--duration", type=int, default=600)
    ap.add_argument("--target", choices=["api", "read"], default="api",
                    help="api = readers share api-1/api-2 with the tablets (before); read = read-1/read-2 (after)")
    args = ap.parse_args()
    global apis
    urls = READ_URLS if args.target == "read" and READ_URLS else API_URLS
    apis = itertools.cycle(urls)
    os.makedirs(RESULTS, exist_ok=True)

    start = time.time()
    stop_at = start + args.duration
    threads = [threading.Thread(target=user, args=(stop_at,), daemon=True) for _ in range(args.users)]
    for i, t in enumerate(threads):
        t.start()
        if i % 20 == 19:
            time.sleep(1)                                     # start users over about 10 s
    print(f"{args.users} users started, running {args.duration} s against {urls}")

    while time.time() < stop_at:
        time.sleep(max(0, min(30, stop_at - time.time())))
        with lock:
            done = len(results["summary"]) + len(results["district"])
            bad = errors["summary"] + errors["district"]
        print(f"t={int(time.time() - start)}s requests_ok={done} errors={bad}")
    for t in threads:
        t.join(timeout=15)

    elapsed = args.duration
    with open(os.path.join(RESULTS, "readload.log"), "a") as f:
        f.writelines(lines)
    out = [f"read load finished {datetime.now(timezone.utc).isoformat()}",
           f"users {args.users}  elapsed {elapsed:.0f} s  target {args.target} {urls}"]
    for kind in ("summary", "district"):
        v = results[kind]
        out.append(f"{kind:9s} ok {len(v)}  errors {errors[kind]}  "
                   f"p50 {pct(v, 50):.0f} ms  p95 {pct(v, 95):.0f} ms  p99 {pct(v, 99):.0f} ms  "
                   f"mean {statistics.mean(v) if v else 0:.0f} ms")
    total = len(results["summary"]) + len(results["district"])
    bad = errors["summary"] + errors["district"]
    out.append(f"total ok {total}  errors {bad}  error rate {100 * bad / max(1, total + bad):.2f}%  "
               f"throughput {total / elapsed:.1f} requests/s")
    text = "\n".join(out) + "\n"
    print(text)
    with open(os.path.join(RESULTS, f"summary_readload_{datetime.now().strftime('%Y%m%d_%H%M%S')}.txt"), "w") as f:
        f.write(text)


if __name__ == "__main__":
    main()
