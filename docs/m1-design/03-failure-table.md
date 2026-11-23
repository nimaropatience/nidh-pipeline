# M1 (c) – Failure-scenario table

All five pilot failures, each with how we **detect** it, how the system **tolerates** it while it is happening, how it **recovers**, and how we will **verify** it in Milestones 3–4 (test IDs from Annex A). Annotated drawings: `diagrams/03-partition.png` (failure 2a) and `diagrams/04-overload.png` (failures 3a + 3b). Times are *Assumed* defaults until measured in M4.

| # | Pilot failure | Detect | Tolerate | Recover | Verify |
|---|---|---|---|---|---|
| **1a** | **DB server ran out of disk → 7 h down** | Disk-usage metric per node; alerts at 70% and 85%. Node heartbeat lost → marked dead in ~10 s. | 3 DB nodes in 3 zones; every range has 3 replicas, so 2 still form a majority. No single DB server exists. | Add a node or a disk online; ranges rebalance automatically. A dead node's leader roles move to survivors by Raft election in seconds (RTO ≪ 30 min). | **F1** hard-stop one DB node under E1 load: time until writes resume, Lost = 0 (Annex C). |
| **1b** | **Overnight shutdown for maintenance** | Planned: the deploy pipeline checks health before and after each step. | Rolling: one zone at a time is drained and upgraded; the other two keep a majority and serve traffic. API uses blue-green. | Roll back by switching traffic to the old (blue) version, or re-joining the old node. | **E5** rolling restart of one component under E1 load for 10 min: failed vs acknowledged requests. |
| **2a** | **Network cut → split-brain, conflicting records** | Missed heartbeats between zones (failure detector, timeout ~2–3 s). | **Raft majority rule:** the minority side cannot commit, and its broker cannot meet min in-sync = 2, so it returns 503. Only one side ever accepts writes. | When the link heals, the minority rejoins as a follower and copies the log it missed. Nothing to merge. | **F5** isolate one DB node for 2 min: detection time, write p95 during the fault, reconciliation. *(drawing 1)* |
| **2b** | **Tablet clock drift → wrong past/future timestamps** | API compares `device_ts` with server `received_at`; a gap > 10 min or a future date is flagged. | Record is still accepted (never lose a real dose). Ordering uses the server timestamp; `device_ts` is stored as reported, `skew_seconds` and `skew_flag` are kept. | Flagged records go to a data-quality view for follow-up; the tablet is told to resync its clock (NTP) in the sync response. | Generator sends records with skewed clocks (±2 h, future dates): all stored, all flagged, none misordered. |
| **3a** | **Retry storm at peak sync** | Gateway request rate and 429 count; ingestion p95 latency; consumer lag. | Per-facility token bucket + global cap → `429 + Retry-After` instead of slow timeouts. Event log **buffers** the burst in front of the DB. Tablets retry with **exponential back-off + full jitter**. Load shedding in a fixed order. | Autoscale API on CPU, processors on consumer lag (up to 12). Backlog drains after the peak; lag returns to 0. | **E2** campaign burst + step-stress 2×/3×: saturation point, 429 rate, queue lag, Lost = 0. *(drawing 2)* |
| **3b** | **Sensor messages blocked vaccinations in one queue** | Separate lag metric per topic; vaccination lag alert at > 60 s. | Sensors have their **own gateway, topic, partitions, consumers and quotas**. A sensor flood can only slow the sensor lane. | Sensor lane sheds raw readings (keeps 5-min averages) if it falls behind. | **E1/E2** with sensors on: vaccination ACK p95 ≤ 500 ms regardless of sensor rate. *(drawing 2)* |
| **4a** | **Retried uploads → duplicate doses** | Unique-key violations are counted as "duplicates absorbed". | `record_id` (client UUID) is the idempotency key: `INSERT … ON CONFLICT (record_id) DO NOTHING`. A second unique key on `(child_id, vaccine_code, dose_no)` stops the same dose stored under a new ID. | Nothing to repair: duplicates never reach the table. A same-dose row with a different `record_id` goes to review, not to the table. | **E6**: 3% of batches re-sent, one 500-record batch replayed 3×. Annex C: Duplicates = 0. |
| **4b** | **Two clinics edit one child → silent overwrite** | `version` column on `vaccination_record`; a stale version is detected at update time. | **New doses are always new rows**, so concurrent doses never overwrite. Corrections use **optimistic concurrency** (`WHERE version = $expected`) in a serializable transaction. | Policy: **last-writer-wins on the server commit timestamp**; the losing version is kept in `audit_log.old_value`, so nothing is silently lost. | **E6**: ≥ 100 children get two concurrent edits; final state of all 100 matches the policy, and the audit log holds both versions. |
| **4c** | **One big district overloaded one partition** | Per-partition throughput and per-range QPS. | Partition key = **hash(child_id)**, not district, so a district's records spread over all 12 partitions. DB splits busy ranges automatically and spreads range leaders. | Add partitions/nodes; ranges rebalance online. | **Hot-partition** test: 20% of records from one district; compare per-partition load and p95. |
| **5** | **Heavy dashboard queries froze the DB** | Read p95, DB CPU, and write p95 watched together. | **Read path separated:** pre-aggregated `district_coverage` (≤ 30 s), cache (TTL 30 s), public snapshot via CDN, analysts on the analytics copy, cursor pagination. | Cache misses are rebuilt from the pre-aggregated view; public falls back to the last snapshot. | **E3**: 200 virtual users (70% hot keys) during E1: write p95 change ≤ 10%, read p95 ≤ 2 s, freshness ≤ 60 s. |

## Other faults the brief asks for

| Fault | How it is handled |
|---|---|
| Node crash (API, processor, broker) | Stateless services restart and the LB skips them. The processor group rebalances partitions and resumes from the last committed offset (**F3**: kill mid-batch → re-read, dedup absorbs repeats). Broker leader moves to an in-sync replica (**F2**). |
| Slow node / slow network | Timeouts with deadlines on every call; Raft moves leadership away from a slow leader; consumer lag triggers scale-out. **F4**: 500 ms delay + 5% loss processor↔DB, so writes slow but none are lost (offset only committed after the DB commit). |
| Lost messages | The client keeps the record until a 200 OK (ACK only after 2 broker copies). The processor commits the offset only after the DB commit. Result: **at-least-once** delivery. |
| Duplicated messages | Idempotent upsert on `record_id` turns at-least-once into **effectively exactly-once** in the table. |
| Reordered messages | Per-child ordering is kept by partition key; order across children does not matter. Ordering uses the server timestamp, not the device clock. |
| Poison message | 3 tries, then moved to `vax.dlq` with the error; the partition keeps flowing. Invalid records go to `vax.rejects`. |
| API restart during burst | **F6**: tablets get a connection error or 503, keep the batch, retry with jitter to another API copy. |

## Notes for drawing 1 – network partition (`03-partition.png`)

The numbers match the labels on the drawing. Times are *Assumed* defaults, measured in M4.

1. **Link cut** – zone C loses contact with A and B.
2. **Heartbeats lost** (≈ 1–3 s) – the failure detector in A and B marks C as suspect.
3. **New leader** (≈ 3–9 s) – for every data range whose Raft leader was on C, A + B hold an election and choose a new leader. Writes continue on A + B. RPO = 0, because every acknowledged write already had 2 copies.
4. **Minority rejects writes** – C has 1 of 3 votes, so it cannot commit; its broker drops out of the in-sync set, so `acks=all` fails and the API in C answers 503. Nothing is acknowledged in C.
5. **Removed by health check** (≤ 10 s) – the global LB stops sending traffic to C. Tablets that got 503 keep the records and retry with jitter; the retries land on A or B.
6. **Link back** – C rejoins as a follower and copies the log it missed. Nothing to merge, because C never accepted a write.

The pilot (left side) had two racks that both acted as master with no majority rule, so both kept writing and the records conflicted.

## Notes for drawing 2 – evening sync overload (`04-overload.png`)

**Tablet retry rule (exponential back-off with full jitter):** `wait = random(0, min(300 s, 2 s × 2^attempt))`, so attempt 1 waits 0–2 s, attempt 2 waits 0–4 s, attempt 3 waits 0–8 s, capped at 5 minutes. If the server sends `Retry-After`, the tablet waits at least that long. Records stay in the outbox until a 200 OK, and keep the same `record_id`, so a retry can neither lose nor duplicate data. The randomness is what breaks the retry storm: tablets that fail at the same second come back at different times.

**Gateway:** token bucket per facility (1 batch every 10 s, burst of 3) plus a global cap; above it the answer is `429 + Retry-After`.

**Buffer and back-pressure:** the event log absorbs the 815 records/s peak; the processor drains it at a steady rate the DB can handle (autoscaled on consumer lag, up to 12 = number of partitions). If the log cannot reach 2 in-sync copies, the API answers 503 and does not acknowledge.

**Load-shedding order** (cheapest loss first): (1) public dashboard serves the last snapshot; (2) heavy analyst queries are queued or get 429; (3) raw sensor readings are reduced to 5-minute averages; (4) new sync batches get 429 (data still safe on the tablet). An acknowledged record is never dropped.

**Sensor lane:** own gateway, topic, partitions, consumers and quotas, so the 9× sensor volume can only slow the sensor lane, never vaccinations.
