# E3 read and write optimisation

Student: Nimaro Patience, S24B38/029.

E3 found that dashboard reads and tablet writes shared API processes. The change sends reads to separate `read-1` and `read-2` containers, as in the M1 design.

Baseline commands: `docker compose run --rm generator --profile e1` and `docker compose run --rm --entrypoint python generator -m generator.readload`.

Separate-read commands: `docker compose run --rm generator --profile e1` and `docker compose run --rm --entrypoint python generator -m generator.readload --target read`.

| Measure | Before, fresh cluster E3 | After, separate read containers | Label |
|---|---:|---:|---|
| Read error rate | 0.05% | 0.21% | Measured |
| Summary read p95 | 93 ms | 527 ms | Measured |
| District read p95 | 422 ms | 1,616 ms | Measured |
| Write p50 | 34 ms | 37 ms | Measured |
| Write p95 | 221 ms | 305 ms | Measured |
| Write p99 | 929 ms | 1,604 ms | Measured |
| Ingestion throughput | 61.1 records/s | 57.9 records/s | Measured |
| Lost acknowledged records | 0 | 1,107 | Measured |
| Reconcile | PASS | FAIL | Measured |

The separate read containers did not improve this run. Read errors and latency increased. Writes slowed, and reconcile failed. All 1,107 missing IDs were still in the event log in one block on partition 0. The processor offset later moved past the block. Broker leadership changes occurred nearby, but their role is unproven. Fix and verify processor gap detection and replay before claiming this optimisation worked.

The fresh-cluster baseline followed a CockroachDB licence repair. Before repair, the expired trial licence limited concurrent transactions. The earlier E3 run had 23.00% read errors and 6 lost acknowledgements. This licence fix is separate from read and write process separation.

Further processor improvement: keep temporary database errors retryable. Do not treat them as poison after a short retry sequence. Only permanently invalid records should enter the dead letter queue. Before committing an offset, verify each earlier record was stored or deliberately rejected.
