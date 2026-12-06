"""Reconciliation (Annex C): did we lose, invent or double anything?

1. Drain: wait until the processor has read everything (consumer lag = 0).
2. Read the generator logs: sent.log (every record_id we tried) and ack.log (every record_id that got 200 OK).
3. Read the record_ids that are in the database.
4. Compute:
     Lost       = acknowledged ids that are not in the database             (must be 0)
     Phantom    = ids in the database that were never sent                   (must be 0)
     Duplicates = rows sharing a record_id, or sharing child_id + vaccine_code + dose_no (must be 0)
   Invalid records are acknowledged by the API but then rejected by the processor on purpose.
   They are kept in reject_store, so they count as "accounted for", not as lost.
   Stored but never acknowledged is allowed (the client gave up waiting but the record arrived).

Run:  docker compose run --rm --entrypoint python generator -m generator.reconcile
"""
import os
import time
from datetime import datetime, timezone

import psycopg
from confluent_kafka import Consumer, TopicPartition

RESULTS = os.getenv("RESULTS_DIR", "/results")
BROKERS = os.getenv("BROKERS", "redpanda-1:9092,redpanda-2:9092,redpanda-3:9092")
DB_URL = os.getenv("ROOT_DB_URL",
                   "postgresql://root@crdb-1:26257,crdb-2:26257,crdb-3:26257/nidh?sslmode=disable")
TOPIC, GROUP = "vax.records", "vax-processor"

Q_STORED = "SELECT record_id::TEXT FROM vaccination_record"
Q_REJECTED = "SELECT record_id::TEXT FROM reject_store WHERE record_id IS NOT NULL"
Q_DUP_DOSE_REJECTS = "SELECT record_id::TEXT FROM reject_store WHERE reason_code = 'duplicate_dose'"
Q_DUP_ID = "SELECT count(*) - count(DISTINCT record_id) FROM vaccination_record"
Q_DUP_DOSE = """SELECT count(*) FROM (SELECT child_id, vaccine_code, dose_no FROM vaccination_record
                GROUP BY 1, 2, 3 HAVING count(*) > 1) AS d"""


def lag_now():
    """Total messages in vax.records that the processor group has not committed yet."""
    c = Consumer({"bootstrap.servers": BROKERS, "group.id": GROUP, "enable.auto.commit": False})
    try:
        parts = [TopicPartition(TOPIC, p) for p in c.list_topics(TOPIC, timeout=10).topics[TOPIC].partitions]
        total = 0
        for tp in c.committed(parts, timeout=10):
            low, high = c.get_watermark_offsets(tp, timeout=10)
            done = tp.offset if tp.offset >= 0 else low
            total += max(0, high - done)
        return total
    finally:
        c.close()


def drain(timeout=300):
    started = time.time()
    while time.time() - started < timeout:
        lag = lag_now()
        print(f"consumer lag = {lag}")
        if lag == 0:
            time.sleep(3)                      # the last batch may still be in its DB transaction
            if lag_now() == 0:
                return True
        time.sleep(5)
    return False


def read_ids(name):
    path = os.path.join(RESULTS, name)
    if not os.path.exists(path):
        return set()
    with open(path) as f:
        return {line.strip().split(",")[1] for line in f if "," in line}


def read_pairs():
    path = os.path.join(RESULTS, "conflicts.log")
    if not os.path.exists(path):
        return []
    with open(path) as f:
        return [tuple(line.strip().split(",")[1:3]) for line in f if line.count(",") >= 2]


def main():
    drained = drain()
    sent, acked = read_ids("sent.log"), read_ids("ack.log")
    with psycopg.connect(DB_URL, autocommit=True) as conn:
        stored = {r[0] for r in conn.execute(Q_STORED)}
        rejected = {r[0] for r in conn.execute(Q_REJECTED)}
        dup_id = conn.execute(Q_DUP_ID).fetchone()[0]
        dup_dose = conn.execute(Q_DUP_DOSE).fetchone()[0]
        dose_rejects = {r[0] for r in conn.execute(Q_DUP_DOSE_REJECTS)}

    lost = acked - stored - rejected
    phantom = stored - sent

    # E6 conflicts: every pair must end with exactly one winner stored and the other one
    # in reject_store as duplicate_dose (policy: first committed record wins)
    pairs = read_pairs()
    good = sum(1 for a, b in pairs if (a in stored) != (b in stored) and ({a, b} - stored) <= dose_rejects)
    broken = len(pairs) - good
    ok = drained and not lost and not phantom and dup_id == 0 and dup_dose == 0 and broken == 0
    lines = [
        f"reconcile at {datetime.now(timezone.utc).isoformat()}",
        f"drained (lag 0)                     {'yes' if drained else 'NO (timed out)'}",
        f"sent ids (sent.log)                 {len(sent)}",
        f"acknowledged ids (ack.log)          {len(acked)}",
        f"stored in vaccination_record        {len(stored)}",
        f"acked but rejected on purpose       {len(acked & rejected)}",
        f"stored but never acked (allowed)    {len(stored - acked)}",
        "",
        f"LOST       (acked, not in DB)       {len(lost)}",
        f"PHANTOM    (in DB, never sent)      {len(phantom)}",
        f"DUPLICATES (same record_id)         {dup_id}",
        f"DUPLICATES (same child+vaccine+dose) {dup_dose}",
        f"CONFLICT PAIRS (E6)                 {len(pairs)}  resolved by policy {good}, broken {broken}",
        "",
        f"RESULT: {'PASS' if ok else 'FAIL'}",
        "",
        "queries used:",
        "  " + Q_STORED, "  " + Q_REJECTED, "  " + Q_DUP_ID, "  " + " ".join(Q_DUP_DOSE.split()),
    ]
    if lost:
        lines += ["", "first lost ids:"] + ["  " + i for i in sorted(lost)[:20]]
    if phantom:
        lines += ["", "first phantom ids:"] + ["  " + i for i in sorted(phantom)[:20]]
    text = "\n".join(lines) + "\n"
    print(text)
    name = f"reconcile_{datetime.now().strftime('%Y%m%d_%H%M%S')}.txt"
    with open(os.path.join(RESULTS, name), "w") as f:
        f.write(text)


if __name__ == "__main__":
    main()
