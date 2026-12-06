"""Read path (step 9 of the data-flow diagram): coverage for dashboards.

GET /v1/coverage?district=D001   header X-API-Key
  * district_officer  -> only their own district (any other district = 403)
  * national_analyst  -> any district, or all districts page by page (cursor pagination)
  * every read, including refused ones, is written to audit_log
  * answers come from Redis (kept 30 s); on a cache miss we read district_coverage
GET /v1/public/summary  -> national totals for the public dashboard (no key, cached 60 s)
"""
import json
import os
import time
from datetime import datetime, timezone

import redis
from fastapi import APIRouter, Header
from fastapi.responses import JSONResponse
from prometheus_client import Counter, Histogram
from psycopg_pool import ConnectionPool

DB_URL = os.getenv("DB_URL", "postgresql://nidh_app@crdb-1:26257,crdb-2:26257,crdb-3:26257/nidh?sslmode=disable")
REDIS_URL = os.getenv("REDIS_URL", "redis://redis:6379/0")
CACHE_TTL_S = 30
PAGE_SIZE = 20

router = APIRouter()
pool = ConnectionPool(DB_URL, min_size=1, max_size=5, open=False, kwargs={"autocommit": True})
cache = redis.Redis.from_url(REDIS_URL, socket_timeout=1)

READS = Counter("nidh_read_requests_total", "Coverage reads by result", ["status", "source"])
READ_LATENCY = Histogram("nidh_read_request_seconds", "Time to answer a coverage read",
                         buckets=[0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1, 2])


def db():
    if pool.closed:
        pool.open(wait=False)
    return pool.connection()


def find_user(api_key):
    with db() as conn:
        return conn.execute(
            """SELECT u.user_id, u.username, r.name, u.district_id
               FROM users u JOIN roles r ON r.role_id = u.role_id
               WHERE u.api_key = %s AND u.active""", (api_key,)).fetchone()


def audit(user_id, action, district, outcome):
    with db() as conn:
        conn.execute("""INSERT INTO audit_log (user_id, action, resource, district_id, outcome)
                        VALUES (%s, %s, '/v1/coverage', %s, %s)""", (user_id, action, district, outcome))


def cached(key, ttl, load):
    """Return (data, source). Try Redis first; if Redis is down we still answer from the database."""
    try:
        hit = cache.get(key)
        if hit:
            return json.loads(hit), "cache"
    except Exception:
        pass
    data = load()
    try:
        cache.setex(key, ttl, json.dumps(data, default=str))
    except Exception:
        pass
    return data, "db"


def load_districts(districts):
    with db() as conn:
        rows = conn.execute(
            """SELECT district_id, vaccine_code, dose_no, sum(doses_given)::INT, max(refreshed_at)
               FROM district_coverage WHERE district_id = ANY(%s)
               GROUP BY 1, 2, 3 ORDER BY 1, 2, 3""", (districts,)).fetchall()
    out = {}
    for d, vac, dose, n, refreshed in rows:
        out.setdefault(d, []).append({"vaccine": vac, "dose": dose, "doses_given": n,
                                      "refreshed_at": refreshed.isoformat()})
    return out


def answer(status, body, started, source="none"):
    READS.labels(status=str(status), source=source).inc()
    READ_LATENCY.observe(time.perf_counter() - started)
    return JSONResponse(status_code=status, content=body)


@router.get("/v1/coverage")
def coverage(district: str | None = None, cursor: str = "", x_api_key: str | None = Header(default=None)):
    started = time.perf_counter()
    user = find_user(x_api_key) if x_api_key else None
    if user is None:
        audit(None, "DENY", district, 401)
        return answer(401, {"error": "unknown API key"}, started)
    user_id, username, role, own_district = user

    # role check: a district officer may only see their own district
    if role == "district_officer":
        if district != own_district:
            audit(user_id, "DENY", district, 403)
            return answer(403, {"error": f"{username} may only read district {own_district}"}, started)
    elif role not in ("national_analyst", "admin"):
        audit(user_id, "DENY", district, 403)
        return answer(403, {"error": "role not allowed"}, started)

    if district:                                         # one district
        data, source = cached(f"coverage:{district}", CACHE_TTL_S, lambda: load_districts([district]))
        body = {"district": district, "coverage": data.get(district, []), "next_cursor": None}
    else:                                                # all districts, one page at a time
        def load_page():
            with db() as conn:
                ids = [r[0] for r in conn.execute(
                    """SELECT DISTINCT district_id FROM district_coverage
                       WHERE district_id > %s ORDER BY district_id LIMIT %s""", (cursor, PAGE_SIZE)).fetchall()]
            return {"districts": load_districts(ids) if ids else {},
                    "next_cursor": ids[-1] if len(ids) == PAGE_SIZE else None}
        page, source = cached(f"coverage:ALL:{cursor}", CACHE_TTL_S, load_page)
        body = {"coverage": page["districts"], "next_cursor": page["next_cursor"]}

    audit(user_id, "READ", district or "ALL", 200)
    body.update(source=source, served_at=datetime.now(timezone.utc).isoformat())
    return answer(200, body, started, source)


@router.get("/v1/public/summary")
def public_summary():
    """National totals for the public dashboard: no names, no key, cached for 60 s."""
    started = time.perf_counter()

    def load():
        with db() as conn:
            rows = conn.execute("""SELECT vaccine_code, dose_no, sum(doses_given)::INT FROM district_coverage
                                   GROUP BY 1, 2 ORDER BY 1, 2""").fetchall()
            district_count = conn.execute(
                "SELECT count(DISTINCT district_id) FROM district_coverage"
            ).fetchone()[0]
        return {
            "national": [{"vaccine": v, "dose": d, "doses_given": n} for v, d, n in rows],
            "district_count": district_count,
        }
    data, source = cached("public:summary", 60, load)
    return answer(200, {**data, "source": source,
                        "served_at": datetime.now(timezone.utc).isoformat()}, started, source)
