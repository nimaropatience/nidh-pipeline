"""Synthetic load generator (Annex A and Annex B).

It acts as all the tablets and fridge sensors at once:
  * vaccination records go to the ingestion API (POST /v1/sync) in batches, one batch per
    facility per tick, sent to api-1 and api-2 in turn (if one fails, the next try goes to the other)
  * fridge sensor readings go straight to the sensor.readings topic (acting as the sensor gateway)

Every child id, facility, batch number and device is made up here (prefix SYN-). No real data.

Logs written to results/ (Annex C):
  sent.log      every record_id we try to send (time, record_id)
  ack.log       every record_id whose batch got 200 OK (time, record_id)
  latency.log   one line per HTTP request (time, status, ms, records, api, attempt)
  summary_*.txt the totals and p50/p95/p99 for the run

Examples (from the nidh-pipeline folder):
  docker compose run --rm generator --profile smoke        # 30 s quick test
  docker compose run --rm generator --profile e1           # E1 baseline, 10 min at 611/k records/s
  docker compose run --rm generator --profile burst        # E2 campaign burst
  docker compose run --rm generator --profile step         # E2 step stress (2x then 3x plateau)
  docker compose run --rm generator --profile e1 --resend-pct 3 --replay500 3 --conflicts 100   # E6
"""
import argparse
import itertools
import json
import os
import random
import statistics
import threading
import time
import uuid
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timedelta, timezone

import requests
from confluent_kafka import Producer

RESULTS = os.getenv("RESULTS_DIR", "/results")
API_URLS = os.getenv("API_URLS", "http://api-1:8000,http://api-2:8000").split(",")
BROKERS = os.getenv("BROKERS", "redpanda-1:9092,redpanda-2:9092,redpanda-3:9092")
TOKEN = os.getenv("DEVICE_TOKEN", "mock-device-token")

# every (vaccine, dose) pair a child can get, 15 in total
COMBOS = [("BCG", 1), ("OPV", 1), ("OPV", 2), ("OPV", 3), ("PENTA", 1), ("PENTA", 2), ("PENTA", 3),
          ("PCV", 1), ("PCV", 2), ("PCV", 3), ("ROTA", 1), ("ROTA", 2), ("IPV", 1), ("MCV", 1), ("MCV", 2)]
CHILDREN = 1_000_000            # pool of synthetic children (Annex B)
DISTRICTS = 150
HOT_DISTRICT = "D001"           # 20% of all records go here (hot partition test)
MAX_ATTEMPTS = 8                # tries per batch before we give up and log it as failed

lock = threading.Lock()
api_cycle = itertools.cycle(API_URLS)
stats = {"sent": 0, "acked": 0, "failed": 0, "invalid": 0, "skewed": 0, "resent": 0, "retries": 0,
         "sensor": 0}
latencies = []                  # ms of every successful request
acked_ids = set()               # so a re-sent batch is not counted twice


# ---------- the counter that makes sure (child, vaccine, dose) never repeats ----------
STATE_FILE = os.path.join(RESULTS, "gen_state.json")


def reserve(n):
    """Take the next n numbers from the counter and save the new value BEFORE using them,
    so even if the generator crashes, a number is never used twice."""
    with lock:
        try:
            start = json.load(open(STATE_FILE))["next"]
        except (FileNotFoundError, ValueError, KeyError):
            start = 0
        json.dump({"next": start + n}, open(STATE_FILE, "w"))
    return range(start, start + n)


def child_and_combo(n):
    """Number n -> one unique (child, vaccine, dose). Child n // 15 gets combo n % 15."""
    child = (n // len(COMBOS)) % CHILDREN
    vaccine, dose = COMBOS[n % len(COMBOS)]
    return "SYN-%010d" % child, vaccine, dose


# ---------- facilities, districts and tablets (scaled by k) ----------
def district_of(facility_no):
    return "D%03d" % ((facility_no - 1) % DISTRICTS + 1)


def setup_world(k):
    facilities = 3200 // k
    hot = [f for f in range(1, facilities + 1) if district_of(f) == HOT_DISTRICT]
    other = [f for f in range(1, facilities + 1) if district_of(f) != HOT_DISTRICT]
    return {"facilities": facilities, "tablets": 2240 // k, "sensors": 3200 // k, "hot": hot, "other": other}


def make_record(n, facility_no, world, args, now):
    child, vaccine, dose = child_and_combo(n)
    device_ts = now
    if random.random() < args.skew_pct / 100:                 # some tablets have a wrong clock
        device_ts = now + timedelta(minutes=random.choice([-1, 1]) * random.randint(15, 120))
        stats["skewed"] += 1
    if random.random() < args.invalid_pct / 100:              # some records are wrong on purpose
        vaccine, dose = random.choice([("XYZ", 1), ("BCG", 5)])
        stats["invalid"] += 1
    rec = {
        "record_id": str(uuid.uuid4()),
        "child_id": child,
        "facility_id": "F%04d" % facility_no,
        "district_id": district_of(facility_no),
        "vaccine_code": vaccine, "dose_no": dose,
        "batch_no": "SYN-BATCH-%05d" % random.randint(1, 500),
        "device_id": "SYN-TAB-%04d" % ((facility_no - 1) % world["tablets"] + 1),
        "administered_at": (now - timedelta(minutes=random.randint(0, 60))).isoformat(),
        "device_ts": device_ts.isoformat(),
        "payload": "",
    }
    rec["payload"] = "x" * max(0, 1024 - len(json.dumps(rec)))   # pad the record to about 1 KB
    return rec


# ---------- logs ----------
def log(name, lines):
    with lock, open(os.path.join(RESULTS, name), "a") as f:
        f.writelines(lines)


def now_iso():
    return datetime.now(timezone.utc).isoformat()


# ---------- sending one batch, with retries ----------
def send_batch(batch, first_time=True):
    if first_time:
        log("sent.log", [f"{now_iso()},{r['record_id']}\n" for r in batch["records"]])
        with lock:
            stats["sent"] += len(batch["records"])
    for attempt in range(1, MAX_ATTEMPTS + 1):
        with lock:
            url = next(api_cycle)                              # api-1, api-2, api-1, ... (failover)
        started = time.perf_counter()
        try:
            r = requests.post(url + "/v1/sync", json=batch, timeout=20,
                              headers={"Authorization": f"Bearer {TOKEN}"})
            status, retry_after = r.status_code, float(r.headers.get("Retry-After", 0))
        except requests.RequestException:
            status, retry_after = 0, 0                        # API down or no answer
        ms = (time.perf_counter() - started) * 1000
        log("latency.log", [f"{now_iso()},{status},{ms:.1f},{len(batch['records'])},{url},{attempt}\n"])

        if status == 200:                                     # ACK: the broker has every record
            log("ack.log", [f"{now_iso()},{r['record_id']}\n" for r in batch["records"]])
            with lock:
                acked_ids.update(r["record_id"] for r in batch["records"])
                stats["acked"] = len(acked_ids)
                latencies.append(ms)
            return True
        if status in (400, 401, 422):                         # our mistake, retrying will not help
            break
        # 429 / 503 / no answer: wait, then try again (the other API gets the next try).
        # Full jitter back-off: a random wait between 0 and 0.5 * 2^attempt s (at most 30 s),
        # so thousands of tablets do not all retry at the same moment (no retry storm).
        with lock:
            stats["retries"] += 1
        time.sleep(retry_after + random.uniform(0, min(30, 0.5 * 2 ** attempt)))
    with lock:
        stats["failed"] += len(batch["records"])
    return False


def send_and_maybe_resend(batch, args):
    ok = send_batch(batch)
    if ok and random.random() < args.resend_pct / 100:       # E6: some tablets send the same batch twice
        with lock:
            stats["resent"] += 1
        send_batch(batch, first_time=False)


# ---------- fridge sensors ----------
def send_sensor_readings(producer, world, count, now):
    for _ in range(count):
        s = random.randint(1, world["sensors"])
        temp = round(random.uniform(2.5, 7.5), 1)
        if random.random() < 0.002:                           # a rare warm fridge -> alert
            temp = round(random.uniform(9.0, 12.0), 1)
        reading = {"sensor_id": "SYN-SENSOR-%04d" % s, "facility_id": "F%04d" % s,
                   "ts": now.isoformat(), "temp_c": temp}
        producer.produce("sensor.readings", key=reading["sensor_id"], value=json.dumps(reading).encode())
    producer.poll(0)
    stats["sensor"] += count



def send_conflicts(n, world):
    """E6 conflicts: n children each get TWO different records (different record_id, different
    facility and tablet) for the same vaccine and dose, sent at the same moment from two threads.
    Policy: the first record committed for a child + vaccine + dose wins, the other one is not
    stored and goes to reject_store as duplicate_dose. The pairs go to conflicts.log so reconcile
    can check that every pair ended with exactly one winner."""
    now = datetime.now(timezone.utc)
    no_noise = argparse.Namespace(skew_pct=0, invalid_pct=0)
    fa, fb = random.sample(world["other"], 2)
    batch_a, batch_b, pairs = [], [], []
    for num in reserve(n):
        a = make_record(num, fa, world, no_noise, now)
        b = make_record(num, fb, world, no_noise, now)          # same child, vaccine and dose
        batch_a.append(a)
        batch_b.append(b)
        pairs.append(f"{now_iso()},{a['record_id']},{b['record_id']},{a['child_id']},{a['vaccine_code']},{a['dose_no']}\n")
    log("conflicts.log", pairs)
    batches = [{"device_id": batch_a[0]["device_id"], "facility_id": batch_a[0]["facility_id"], "records": batch_a},
               {"device_id": batch_b[0]["device_id"], "facility_id": batch_b[0]["facility_id"], "records": batch_b}]
    threads = [threading.Thread(target=send_batch, args=(b,)) for b in batches]
    for t in threads:
        t.start()                                             # both tablets sync at the same time
    for t in threads:
        t.join()
    print(f"sent {n} conflicting pairs (same child, vaccine and dose from two tablets at once)")


# ---------- load shapes (Annex A3), rates in records per second ----------
def rate_at(profile, t, k, custom_rate):
    base, plateau = 611 / k, 815 / k
    if profile == "smoke":
        return 20
    if profile == "e1":
        return base
    if profile == "burst":                                    # ramp 5 min, plateau 15 min, decay 10 min
        if t < 300:
            return plateau * t / 300
        if t < 1200:
            return plateau
        return max(0.0, plateau * (1 - (t - 1200) / 600))
    if profile == "step":                                     # 2x plateau for 5 min, then 3x for 5 min
        return plateau * (2 if t < 300 else 3)
    return custom_rate


DURATIONS = {"smoke": 30, "e1": 600, "burst": 1800, "step": 600}


def main():
    ap = argparse.ArgumentParser(description="NIDH synthetic load generator")
    ap.add_argument("--profile", default="smoke", choices=["smoke", "e1", "burst", "step", "custom"])
    ap.add_argument("--k", type=int, default=10, help="scale divisor (Annex A3)")
    ap.add_argument("--rate", type=float, default=10, help="records/s for --profile custom")
    ap.add_argument("--duration", type=int, help="seconds (default depends on profile)")
    ap.add_argument("--tick", type=float, default=30, help="seconds between syncs (each facility syncs once per tick)")
    ap.add_argument("--workers", type=int, default=32, help="batches sent at the same time (2 APIs x 20 in flight = 40 max)")
    ap.add_argument("--skew-pct", type=float, default=5, help="%% of records with a wrong tablet clock")
    ap.add_argument("--invalid-pct", type=float, default=1, help="%% of records that should be rejected")
    ap.add_argument("--resend-pct", type=float, default=0, help="%% of batches sent twice (E6)")
    ap.add_argument("--replay500", type=int, default=0, help="send one 500-record batch this many times (E6)")
    ap.add_argument("--conflicts", type=int, default=0,
                    help="children that get two different records for the same dose at the same time (E6)")
    ap.add_argument("--no-sensors", action="store_true")
    args = ap.parse_args()

    os.makedirs(RESULTS, exist_ok=True)
    world = setup_world(args.k)
    duration = args.duration or DURATIONS.get(args.profile, 60)
    producer = Producer({"bootstrap.servers": BROKERS, "acks": "all", "enable.idempotence": True})
    pool = ThreadPoolExecutor(max_workers=args.workers)
    futures = []
    print(f"profile={args.profile} k={args.k} duration={duration}s facilities={world['facilities']} "
          f"tablets={world['tablets']} sensors={world['sensors']} apis={API_URLS}")

    if args.conflicts:                                        # E6: two tablets record the same dose at once
        send_conflicts(args.conflicts, world)

    if args.replay500:                                        # E6: the same 500 records, sent N times
        now = datetime.now(timezone.utc)
        f = random.choice(world["other"])
        recs = [make_record(n, f, world, argparse.Namespace(skew_pct=0, invalid_pct=0), now)
                for n in reserve(500)]
        big = {"device_id": recs[0]["device_id"], "facility_id": recs[0]["facility_id"], "records": recs}
        for i in range(args.replay500):
            send_batch(big, first_time=(i == 0))
            time.sleep(2.5)                                   # stay under the facility rate limit
        print(f"replayed one 500-record batch {args.replay500} times")

    start = time.time()
    tick_no, carry = 0, 0.0
    while time.time() - start < duration:
        t = time.time() - start
        now = datetime.now(timezone.utc)

        # how many records this tick (keep the fraction for the next tick)
        want = rate_at(args.profile, t, args.k, args.rate) * args.tick + carry
        count, carry = int(want), want - int(want)

        # pick a facility for every record: 20% in the hot district, the rest spread out
        by_facility = {}
        for n in reserve(count):
            f = random.choice(world["hot"] if random.random() < 0.20 else world["other"])
            by_facility.setdefault(f, []).append(n)

        # one batch per facility per tick (at most 500 records), sent in parallel
        for f, numbers in by_facility.items():
            for i in range(0, len(numbers), 500):
                recs = [make_record(n, f, world, args, now) for n in numbers[i:i + 500]]
                batch = {"device_id": recs[0]["device_id"], "facility_id": recs[0]["facility_id"],
                         "records": recs}
                futures.append(pool.submit(send_and_maybe_resend, batch, args))

        # sensors: each sensor sends one reading per minute
        if not args.no_sensors:
            want_s = world["sensors"] * args.tick / 60
            send_sensor_readings(producer, world, int(want_s + random.random()), now)

        tick_no += 1
        if tick_no % max(1, int(30 / args.tick)) == 0:        # progress line every ~30 s
            print(f"t={int(t)}s rate={rate_at(args.profile, t, args.k, args.rate):.0f}/s "
                  f"sent={stats['sent']} acked={stats['acked']} failed={stats['failed']} "
                  f"retries={stats['retries']} waiting_batches={sum(not x.done() for x in futures)}")
        time.sleep(max(0, start + tick_no * args.tick - time.time()))

    print("load finished, waiting for batches still being retried ...")
    for x in futures:
        x.result()
    producer.flush(30)
    write_summary(args, world, time.time() - start)


def pct(values, p):
    if not values:
        return 0
    values = sorted(values)
    return values[min(len(values) - 1, int(round(p / 100 * (len(values) - 1))))]


def write_summary(args, world, elapsed):
    lines = [
        f"run finished {now_iso()}",
        f"profile {args.profile}  k {args.k}  elapsed {elapsed:.0f} s",
        f"records sent {stats['sent']}  acked (unique) {stats['acked']}  failed {stats['failed']}",
        f"throughput (acked records / elapsed) {stats['acked'] / elapsed:.1f} records/s",
        f"deliberately invalid {stats['invalid']}  skewed clocks {stats['skewed']}",
        f"retries {stats['retries']}  batches re-sent (E6) {stats['resent']}",
        f"sensor readings {stats['sensor']}",
        f"request latency ms  p50 {pct(latencies, 50):.0f}  p95 {pct(latencies, 95):.0f}  "
        f"p99 {pct(latencies, 99):.0f}  mean {statistics.mean(latencies) if latencies else 0:.0f}",
    ]
    text = "\n".join(lines) + "\n"
    print(text)
    name = f"summary_{args.profile}_{datetime.now().strftime('%Y%m%d_%H%M%S')}.txt"
    open(os.path.join(RESULTS, name), "w").write(text)


if __name__ == "__main__":
    main()
