# M1 (d) – Data model

![Logical data model](diagrams/05-datamodel.png)

| Table | Purpose | Key rules |
|---|---|---|
| **vaccination_record** | One row per dose given. Source of truth. | **PK `record_id`** (client UUID v4) = idempotency key: `INSERT … ON CONFLICT (record_id) DO NOTHING`, so a retried batch stores nothing twice. **UNIQUE (`child_id`, `vaccine_code`, `dose_no`)** blocks the same dose arriving under a new ID. `received_at` (server clock) is used for ordering; `device_ts` is kept as reported, with `skew_seconds` and `skew_flag` (> 10 min). `version` supports optimistic concurrency for corrections. |
| **district_coverage** «materialised» | Pre-aggregated totals per district / day / vaccine / dose for dashboards. | Refreshed from the change feed every ≤ 30 s. Small (150 districts × 7 vaccines × 3 doses per day), so hot reads never scan `vaccination_record`. |
| **sensor_reading_agg** | 5-minute min / max / average per fridge. | **PK (`sensor_id`, `window_start`)**; `breach` = outside 2–8 °C. Raw readings kept 30 days (≈ 16.6 GB), then only the 5-minute aggregates are kept. |
| **reject_store** | Dead-letter copy of records that failed validation 3 times. | Keeps `raw_payload` + `reason_code` so a record can be fixed and **replayed**, never silently dropped. |
| **audit_log** «append-only» | Who read or changed what, including denied (403) attempts. | Application role has `INSERT` only (no `UPDATE`/`DELETE`). For corrections, `old_value` keeps the previous version of the row. |
| **users / roles** | Role-based access control. | Roles: `public`, `district_officer`, `national_analyst`, `admin`. `users.district_id` limits a district officer to their own district. |

**Concurrent edits.** A new dose is always a new row, so two clinics recording doses never overwrite each other. A correction to an existing row uses `UPDATE … WHERE record_id = $1 AND version = $2` inside a serializable transaction. If two corrections race, the policy is **last-writer-wins on the server commit timestamp**, and the losing version is saved in `audit_log.old_value`. Nothing is lost silently.

**Partition key – and why.**

- **Event log:** `vax.records` is partitioned on **hash(`child_id`)**. With 1,000,000 synthetic children the hash spreads load evenly over 12 partitions, and all events for one child stay in order on one partition.
- **Database:** rows are range-split on the primary key **`record_id`** (random UUID), so new writes land on many ranges at once.
- **Not district:** one large district sends 20% of traffic, which would overload one partition (the pilot hotspot).
- **Not time:** every new record would go to the last range (a sequential-write hotspot).
- **District queries** use a **hash-sharded index on (`district_id`, `administered_at`)**, so even that index does not have a hot end.

**Datastore semantics.** Distributed SQL with **Raft consensus** (replication factor 3, one replica per zone), **serializable** transactions, automatic range splitting and rebalancing. A transaction can span tables (for example, the record insert plus its audit row). This is leader-based consensus, not a quorum store, so R + W > N does not apply: a write commits when the Raft leader gets acknowledgements from a majority (2 of 3).

**Privacy.** Encrypted at rest (disk) and in transit (TLS). `child_id` is a pseudonymous ID and the prototype holds synthetic `SYN-` data only (Annex B).
