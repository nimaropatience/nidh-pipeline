"""Vaccination processor: vax.records -> CockroachDB  (steps 5, 6 and 7 of the data-flow diagram)

Loop:
  5. read up to 200 messages from vax.records
  6. sort them: poison -> vax.dlq, invalid -> vax.rejects, valid -> one database transaction that
       a) inserts the records with ON CONFLICT DO NOTHING (duplicates are skipped)
       b) adds the newly stored doses to district_coverage (the materialised view)
  7. ONLY AFTER the transaction commits, commit the Kafka offsets.
     If we crash before that, we simply read the same messages again and (a) skips them.
"""
import json
import os
import signal
import time

import psycopg
from confluent_kafka import Consumer, Producer, TopicPartition
from prometheus_client import Counter, Gauge, Histogram, start_http_server

from processor.logic import MAX_ATTEMPTS, Poison, coverage_increments, next_dose_reminder, parse, validate
from sms_mock import gateway

BROKERS = os.getenv("BROKERS", "redpanda-1:9092,redpanda-2:9092,redpanda-3:9092")
DB_URL = os.getenv("DB_URL", "postgresql://nidh_app@crdb-1:26257,crdb-2:26257,crdb-3:26257/nidh?sslmode=disable")

OUTCOMES = Counter("nidh_processor_records_total", "Records by outcome", ["outcome"])
DB_SECONDS = Histogram("nidh_processor_db_seconds", "Time for one database transaction")
LAG = Gauge("nidh_consumer_lag", "Messages waiting in vax.records (consumer lag)")
ERRORS = Counter("nidh_processor_errors_total", "Database errors (batch retried)")

INSERT_SQL = """
INSERT INTO vaccination_record
  (record_id, child_id, vaccine_code, dose_no, facility_id, district_id, batch_no, device_id,
   administered_at, device_ts, received_at, skew_seconds, skew_flag, payload)
VALUES (%(record_id)s, %(child_id)s, %(vaccine_code)s, %(dose_no)s, %(facility_id)s, %(district_id)s,
        %(batch_no)s, %(device_id)s, %(administered_at)s, %(device_ts)s, %(received_at)s,
        %(skew_seconds)s, %(skew_flag)s, %(payload_json)s)
ON CONFLICT DO NOTHING
RETURNING record_id
"""

COVERAGE_SQL = """
INSERT INTO district_coverage (district_id, day, vaccine_code, dose_no, doses_given, refreshed_at)
VALUES (%s, %s, %s, %s, %s, now())
ON CONFLICT (district_id, day, vaccine_code, dose_no)
DO UPDATE SET doses_given = district_coverage.doses_given + excluded.doses_given, refreshed_at = now()
"""

REJECT_SQL = """INSERT INTO reject_store (record_id, reason_code, error_detail, attempts, raw_payload)
                VALUES (%s, %s, %s, %s, %s)"""


def store_valid(conn, valid):
    """One transaction for the whole batch. Returns the records that were really new."""
    new_rows, duplicates, same_dose = [], 0, []
    with conn.transaction():
        cur = conn.cursor()
        for r in valid:
            params = dict(r, payload_json=json.dumps({"padding": r.get("payload", "")}))
            cur.execute(INSERT_SQL, params)
            if cur.fetchone() is not None:
                new_rows.append(r)                     # really stored now
            else:
                # skipped: either the same record_id again (normal retry) or the same dose
                # under a NEW record_id (a real duplicate dose -> send to reject_store for review)
                cur.execute("SELECT 1 FROM vaccination_record WHERE record_id = %s", (r["record_id"],))
                if cur.fetchone() is None:
                    same_dose.append(r)
                else:
                    duplicates += 1
        for (district, day, vaccine, dose), n in coverage_increments(new_rows).items():
            cur.execute(COVERAGE_SQL, (district, day, vaccine, dose, n))
        for r in same_dose:
            cur.execute(REJECT_SQL, (r["record_id"], "duplicate_dose", "same child, vaccine and dose already stored",
                                     1, json.dumps(r)))
    return new_rows, duplicates, len(same_dose)


def store_one_by_one(conn, valid):
    """Fallback after 3 failed batch attempts: store each record alone, collect the ones that fail."""
    new_rows, dups, same, bad = [], 0, 0, []
    for r in valid:
        try:
            n, d, s = store_valid(conn, [r])
            new_rows += n
            dups += d
            same += s
        except Exception as e:
            bad.append((r, str(e)))
    return new_rows, dups, same, bad


def db_is_up(conn) -> bool:
    try:
        conn.execute("SELECT 1")
        return True
    except Exception:
        return False


def reconnect(conn):
    try:
        conn.close()
    except Exception:
        pass
    return connect_db()


def connect_db():
    while True:
        try:
            return psycopg.connect(DB_URL, autocommit=True)
        except Exception as e:
            print("waiting for database:", e)
            time.sleep(3)


def update_lag(consumer):
    total = 0
    for tp in consumer.assignment():
        low, high = consumer.get_watermark_offsets(tp, timeout=2, cached=False)
        committed = consumer.committed([tp], timeout=2)[0].offset
        total += high - (committed if committed >= 0 else low)
    LAG.set(total)

def batch_offsets(msgs):
    """For each partition in the batch: the offset of the next message to read."""
    last = {}
    for m in msgs:
        key = (m.topic(), m.partition())
        last[key] = max(last.get(key, -1), m.offset())
    return [TopicPartition(t, p, o + 1) for (t, p), o in last.items()]

def main():
    start_http_server(9100)                                       # Prometheus reads /metrics here
    consumer = Consumer({"bootstrap.servers": BROKERS, "group.id": "vax-processor",
                         "enable.auto.commit": False,            # we commit ourselves, after the DB
                         "auto.offset.reset": "earliest",
                         "session.timeout.ms": 10000})           # a dead processor is noticed in ~10 s
    consumer.subscribe(["vax.records"])
    side = Producer({"bootstrap.servers": BROKERS, "acks": "all"})   # for vax.rejects and vax.dlq
    conn = connect_db()
    last_lag = 0.0
    print("processor started")

    # when Docker stops the container, leave the consumer group cleanly
    stopping = {"now": False}
    signal.signal(signal.SIGTERM, lambda *_: stopping.update(now=True))

    while not stopping["now"]:
        if time.time() - last_lag > 5:
            try:
                update_lag(consumer)
            except Exception:
                pass
            last_lag = time.time()

        msgs = [m for m in consumer.consume(num_messages=200, timeout=1.0) if m.error() is None]
        if not msgs:
            continue

        valid, rejects, poison = [], [], []
        for m in msgs:
            for attempt in range(1, MAX_ATTEMPTS + 1):      # try a message up to 3 times
                try:
                    rec = parse(m.value())
                    reason = validate(rec)
                    (rejects if reason else valid).append((rec, reason) if reason else rec)
                    break
                except Poison as e:
                    if attempt == MAX_ATTEMPTS:
                        poison.append((m.value(), m.key(), str(e)))

        # one database transaction for all valid records. On a DB error we do NOT commit offsets;
        # we retry the same batch. If it fails 3 times while the DB is up, we try each record on
        # its own and treat the one that still fails as poison.
        new_rows, dups, same_dose, attempt = [], 0, 0, 0
        while valid:
            try:
                started = time.perf_counter()
                new_rows, dups, same_dose = store_valid(conn, valid)
                DB_SECONDS.observe(time.perf_counter() - started)
                break
            except Exception as e:
                attempt += 1
                ERRORS.inc()
                print(f"database error (attempt {attempt}), retrying the same batch:", e)
                time.sleep(2)
                conn = reconnect(conn)
                if attempt >= MAX_ATTEMPTS and db_is_up(conn):
                    new_rows, dups, same_dose, bad = store_one_by_one(conn, valid)
                    poison += [(json.dumps(r).encode(), r.get("child_id", "").encode(), why) for r, why in bad]
                    break

        # rejects -> vax.rejects, poison -> vax.dlq (wait until the broker has them)
        for rec, reason in rejects:
            side.produce("vax.rejects", key=rec.get("child_id"), value=json.dumps(dict(rec, reason=reason)).encode())
        for raw, key, why in poison:
            side.produce("vax.dlq", key=key, value=raw, headers={"error": why[:200]})
        side.flush(10)

        # keep a copy of every reject and poison message in reject_store
        while rejects or poison:
            try:
                with conn.transaction():
                    for rec, reason in rejects:
                        conn.execute(REJECT_SQL, (rec.get("record_id"), reason, None, 1, json.dumps(rec)))
                    for raw, key, why in poison:
                        conn.execute(REJECT_SQL, (None, "poison", why[:500], MAX_ATTEMPTS,
                                                  json.dumps({"raw": raw.decode("utf-8", "replace")[:2000]})))
                break
            except Exception as e:
                print("could not write reject_store, retrying:", e)
                time.sleep(2)
                conn = reconnect(conn)

        # step 7: the database has it -> now it is safe to move the bookmark forward.
        # We commit the exact offsets of this batch (last offset + 1 per partition),
        # so it also works straight after a replay (rpk group seek).
        consumer.commit(offsets=batch_offsets(msgs), asynchronous=False)

        OUTCOMES.labels("stored").inc(len(new_rows))
        OUTCOMES.labels("duplicate_skipped").inc(dups)
        OUTCOMES.labels("duplicate_dose").inc(same_dose)
        OUTCOMES.labels("rejected").inc(len(rejects))
        OUTCOMES.labels("dlq").inc(len(poison))

        for r in new_rows:                                  # next-dose reminders (mock SMS)
            text = next_dose_reminder(r)
            if text:
                gateway.send(to="SYN-CAREGIVER-" + r["child_id"][-4:], text=text, kind="reminder")
        print(f"batch: stored={len(new_rows)} dup={dups} dup_dose={same_dose} "
              f"rejected={len(rejects)} dlq={len(poison)}")


    consumer.close()                                    # tell Redpanda we have left the group
    print("processor stopped cleanly")


if __name__ == "__main__":
    main()
