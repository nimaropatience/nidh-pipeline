# Milestone 4 experiment log

Student: Nimaro Patience, S24B38/029.

All data is synthetic. Numeric results are labelled Measured, Calculated, or Assumed. Commands are shown as used or documented.

## E1 baseline, three runs

Command: `docker compose run --rm generator --profile e1`, then `powershell -ExecutionPolicy Bypass -File .\scripts\reconcile.ps1`.

| Run | Throughput | Write p95 | Failed | Lost | Reconcile |
|---|---:|---:|---:|---:|---|
| Run 1 | Measured 61.1 records/s | Measured 55 ms | Measured 0 | Measured 0 | Measured PASS |
| Run 2 | Measured 60.7 records/s | Measured 73 ms | Measured 0 | Measured 0 | Measured PASS |
| Run 3 | Measured 61.1 records/s | Measured 78 ms | Measured 0 | Measured 0 | Measured PASS |
| Mean and spread | Calculated mean 61.0 records/s. Range 60.7 to 61.1, spread 0.4 records/s. | Calculated mean 68.7 ms. Range 55 to 78 ms. | | | |

## E2 burst and step

Burst command: `docker compose run --rm generator --profile burst`. Measured 110,025 sent and acknowledged, 0 failed, 60.1 records/s and p95 88 ms. Reconcile passed with 0 lost and 0 duplicates. The generator backlog grew during decay.

Step command: `docker compose run --rm generator --profile step`. Measured 119,805 acknowledged, 0 failed and 199.7 records/s. The step profile tested 163 and 244 records/s plateaus. The E2 notes report ingestion accepted at least 244 records/s with 0 failed. Processor drain was measured at about 113 records/s from lag 8,805 to 2,005 in 60 seconds. E2 summary gives 113 to 120 records/s. Reconcile passed with 0 lost and 0 duplicates. Background database cleanup used 37% to 50% CPU while idle according to E2 notes.

## E3 concurrent read load

### Shared API before licence repair

Commands: `docker compose run --rm generator --profile e1` and `docker compose run --rm --entrypoint python generator -m generator.readload`. Reads and writes shared `api-1` and `api-2`. Measured read errors were 23.00%, 7,101 errors. Summary p95 was 1,434 ms and district p95 was 1,542 ms. Ingestion was 35.9 records/s with write p95 321 ms. Reconcile drained but failed with 6 lost acknowledgements. Processor logs show transaction errors from the CockroachDB licence limit and 6 temporary failures sent to poison handling.

### Fresh cluster after licence repair

Commands were the same as above. Measured read errors were 0.05%, or 29 errors. Summary p95 was 93 ms and district p95 422 ms. Ingestion was 61.1 records/s with write p95 221 ms. Reconcile passed with 0 lost and 0 duplicates.

### Separate read containers

Commands: `docker compose run --rm generator --profile e1` and `docker compose run --rm --entrypoint python generator -m generator.readload --target read`. Measured read errors were 0.21%, or 110 errors. Summary p95 was 527 ms and district p95 1,616 ms. Ingestion was 57.9 records/s with write p95 305 ms. Reconcile drained but failed with 1,107 lost acknowledgements.

The investigation found all 1,107 IDs still in Redpanda in one block on partition 0. The processor offset advanced past the block. Redpanda leadership changes occurred nearby, but the cause is unproven. This run does not show a successful optimisation. The processor offset code needs a gap check and safe replay.

## E4 faults

### F1 database node

Command: `powershell -ExecutionPolicy Bypass -File .\scripts\fault.ps1 -F 1` during `docker compose run --rm generator --profile e1 --duration 780`. Measured fault duration was 2 minutes 13 seconds. The node was marked unavailable within 25 seconds. Ingestion acknowledged 49,491 with 0 failed. Lag peaked near 13,600 and drained to 0. Reconcile passed with 0 lost. Backlog was already growing before the fault, likely due to laptop load.

### F2 broker

Command: `powershell -ExecutionPolicy Bypass -File .\scripts\fault.ps1 -F 2`. Measured fault duration was 2 minutes 7 seconds. Detection was within 15 seconds. Ingestion acknowledged 49,491 with 0 failed. There were 9 under-replicated and 0 leaderless partitions at detection. Reconcile passed with 0 lost.

### F3 processor

Command: `powershell -ExecutionPolicy Bypass -File .\scripts\fault.ps1 -F 3`. Measured downtime was 31 seconds. Ingestion acknowledged 47,658 with 0 failed. Processor resumed from its last committed offset. Reconcile passed with 0 lost and 0 duplicates.

### F5 network partition

Command: `powershell -ExecutionPolicy Bypass -File .\scriptsault.ps1 -F 5` during `docker compose run --rm generator --profile e1 --duration 780`. Files: `f5_summary.txt`, `f5_faults.log`, `f5_reconcile.txt`.

Measured partition duration was 2 minutes 3 seconds (crdb-3 disconnected 07:56:06, reconnected 07:58:09, local time). Ingestion acknowledged 49,491 records with 0 failed at 61.1 records/s. Write p50 was 18 ms, p95 69 ms and p99 570 ms, with 23 retries. The two nodes that kept a majority continued to accept writes, as expected for a Raft group that needs 2 of 3. Detection time was not recorded in the saved files, so it is not reported here.

Reconcile result: Measured 0 lost, 0 duplicate record_ids and 0 logical duplicates, but the overall result was **FAIL** because of 25,257 phantom records (stored but never sent). Three reconcile runs (05:09:23, 05:09:44 and 05:10:18 UTC) gave identical numbers. The database held 74,275 records, while this run sent 49,491 (473 of them rejected on purpose). The first phantom ids I checked appear in the archived sent log of the earlier 2 December demo run (`results/archive_20261206_075012/sent.log`), so the database still contained records from before this run. The reset before the run did not empty the tables, and the reason is not proven. The phantoms are leftover data and not a fault effect. This run therefore does not count as a clean F5 pass. F5 must be rerun after `reset.ps1` shows `records_now = 0`.

## E5 rolling restart

Command: `powershell -ExecutionPolicy Bypass -File .\scripts\rolling.ps1` during E1. Measured API recovery was 10 seconds and 14 seconds. It acknowledged 36,660 with 0 failed. There were 148 retries during restart, p95 was 72 ms, and reconcile passed with 0 lost. The notes record about 370 retries after load completion, possibly due to laptop sleep. The latency log also shows 503 timeouts after the api-2 restart.

## E6 duplicates and conflicts

Command: `docker compose run --rm generator --profile e1 --resend-pct 3 --replay500 3 --conflicts 100`. Measured 28,195 acknowledged, 0 failed, 118 resent batches, and 100 conflict pairs. Reconcile passed with 0 lost and no duplicates by either key. All 100 conflict pairs were resolved by policy. The laptop slept at about 420 seconds and p99 was 1,362 ms.

## D1 durability

Command: `powershell -ExecutionPolicy Bypass -File .\scripts\d1.ps1`. Measured 20 of 20 acknowledged records remained present after the API and broker kills. Reconcile passed with 0 lost, 0 phantom, and 0 duplicates.

## General notes

The CockroachDB licence grace period expired during the earlier E3 run. The transaction limit caused temporary database errors. Some temporary errors were treated as poison, contributing to 6 lost acknowledgements. A licence repair improved the fresh-cluster E3 result. Background cleanup used substantial CPU after repeated resets. Laptop sleep affected E5 and E6 timing. The API-2 restart was followed by 503 timeouts. These are laptop measurements, not production guarantees.
