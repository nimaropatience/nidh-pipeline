"""NIDH ingestion API: POST /v1/sync

Steps for every batch (same numbers as the M1 data-flow diagram):
  2. check the device token, the schema and the rate limit
  3. write every record to vax.records with acks=all
  4. ACK POINT: only when the broker has confirmed ALL records do we answer 200 OK
If something goes wrong we answer 429 or 503 and the tablet keeps the batch and retries.
"""
import asyncio
import json
import os
import time
from datetime import datetime, timezone

from fastapi import FastAPI, Header
from fastapi.responses import JSONResponse
from prometheus_client import Counter, Histogram, make_asgi_app

from api.producer import SafeProducer
from api.read import router as read_router
from api.ratelimit import TokenBucket
from api.schemas import SyncBatch

BROKERS = os.getenv("BROKERS", "redpanda-1:9092,redpanda-2:9092,redpanda-3:9092")
TOPIC = "vax.records"
DEVICE_TOKEN = os.getenv("DEVICE_TOKEN", "mock-device-token")        # MOCK credential (Annex B)
SKEW_LIMIT_S = 600                                                     # 10 minutes
MAX_IN_FLIGHT = int(os.getenv("MAX_IN_FLIGHT", "20"))                  # batches handled at once

app = FastAPI(title="NIDH ingestion + read API")
app.include_router(read_router)                 # read path: /v1/coverage, /dashboard
app.mount("/metrics", make_asgi_app())           # Prometheus reads the numbers from here

REQUESTS = Counter("nidh_api_requests_total", "Sync requests by result", ["status"])
LATENCY = Histogram("nidh_api_request_seconds", "Time to answer a sync request",
                    buckets=[0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1, 2.5, 5, 10])
RECORDS_ACKED = Counter("nidh_records_acked_total", "Records acknowledged with 200 OK")

producer = SafeProducer(BROKERS)
bucket = TokenBucket(rate=float(os.getenv("RATE_LIMIT_PER_FACILITY", "1")),
                     burst=int(os.getenv("RATE_LIMIT_BURST", "3")))
in_flight = 0


def answer(status: int, body: dict, started: float, retry_after: int | None = None):
    REQUESTS.labels(status=str(status)).inc()
    LATENCY.observe(time.perf_counter() - started)
    headers = {"Retry-After": str(retry_after)} if retry_after else None
    return JSONResponse(status_code=status, content=body, headers=headers)


@app.get("/health")
def health():
    return {"status": "ok"}


@app.post("/v1/sync")
async def sync(batch: SyncBatch, authorization: str | None = Header(default=None)):
    global in_flight
    started = time.perf_counter()

    # --- step 2: checks ------------------------------------------------------
    if authorization != f"Bearer {DEVICE_TOKEN}":
        return answer(401, {"error": "unknown device"}, started)
    if not bucket.allow(batch.facility_id):
        return answer(429, {"error": "too many batches from this facility"}, started, retry_after=2)
    if in_flight >= MAX_IN_FLIGHT:
        return answer(429, {"error": "server busy"}, started, retry_after=2)

    # --- step 3: send every record to Redpanda -------------------------------
    in_flight += 1
    try:
        received_at = datetime.now(timezone.utc)               # server clock, used for ordering
        futures = []
        for r in batch.records:
            msg = r.model_dump(mode="json")
            skew = (r.device_ts - received_at).total_seconds()
            msg["received_at"] = received_at.isoformat()
            msg["skew_seconds"] = int(skew)
            msg["skew_flag"] = abs(skew) > SKEW_LIMIT_S        # clock drift check
            # key = child_id, so one child's records always go to the same partition (in order)
            futures.append(producer.send(TOPIC, key=r.child_id, value=json.dumps(msg).encode()))

        # --- step 4: ACK POINT, wait until the broker confirms ALL records ----
        try:
            await asyncio.wait_for(asyncio.gather(*[asyncio.wrap_future(f) for f in futures]), timeout=12)
        except Exception as e:
            # fewer than 2 brokers, timeout, ... -> no ACK, the tablet keeps the batch and retries
            return answer(503, {"error": "could not store safely, retry later", "detail": str(e)[:200]},
                          started, retry_after=5)
    except BufferError:
        return answer(429, {"error": "producer queue full"}, started, retry_after=2)
    finally:
        in_flight -= 1

    RECORDS_ACKED.inc(len(batch.records))
    return answer(200, {"status": "ok", "acked": len(batch.records),
                        "record_ids": [str(r.record_id) for r in batch.records]}, started)
