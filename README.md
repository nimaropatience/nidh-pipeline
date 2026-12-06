# NIDH Data Pipeline (DSC3219 Cloud and Distributed Systems)

Student: Nimaro Patience, Reg. No. S24B38/029, Advent 2026.

This is my prototype of the National Immunisation Data Hub (NIDH) pipeline. Tablets in health facilities sync vaccination records to an ingestion API. The API puts every record on a replicated message queue and only answers 200 OK after the brokers have confirmed it. A processor reads the queue, checks each record and stores it in a replicated database. Fridge sensors send temperature readings on a separate topic, and a sensor consumer raises fridge alerts. District officers and national analysts read coverage through a read API and a small dashboard.

All data is wholly synthetic. Every child, facility, batch, device and sensor id is made up by my own generator and starts with `SYN-` (Annex B). SMS messages only go to a mock log file. All credentials are mock values.

## 1. Test machine and scale

| Item | Value |
|---|---|
| Laptop | 11th Gen Intel Core i7-1165G7 @ 2.80 GHz, 4 cores, 8 threads |
| RAM | 16 GB |
| OS | Windows, with Docker Desktop (WSL 2 engine) |
| Scale divisor | k = 10 (Annex A3 default) |
| What k = 10 means | 320 facilities and sensors, 224 tablets, E1 baseline of 61 records per second and about 5 sensor readings per second |

I chose k = 10 because the whole pipeline (3 brokers, 3 database nodes, 2 APIs and the rest) uses about 6 GB of RAM at this scale, which leaves room on a 16 GB laptop. At k = 10 the E1 baseline ran three times with no failed records (see `docs/m4-experiments/`).

## 2. Prerequisites

* Docker Desktop with Docker Compose v2, running, with at least 8 GB of memory given to it.
* Internet access the first time, to download the images and Python packages.
* PowerShell (already on Windows). The helper scripts are in `scripts/`.

## 3. Start the pipeline (one command)

From the `nidh-pipeline` folder:

```powershell
docker compose up -d --build
```

The first build takes a few minutes. Compose starts the brokers and database first, then `topics-init` creates the topics and `db-init` loads the schema and mock users, then the APIs, processor, sensor consumer, dashboard and monitoring start.

## 4. Check that it is healthy

```powershell
docker compose ps
docker exec redpanda-1 rpk cluster health
docker exec crdb-1 cockroach node status --insecure --host=crdb-1
```

Every container should be `running` or `healthy` (`topics-init` and `db-init` exit after they finish, that is normal). Redpanda should say `Healthy: true` and all 3 CockroachDB nodes should be live.

| What | Address |
|---|---|
| Ingestion API | http://localhost:8001 and http://localhost:8002 (two instances) |
| Coverage dashboard (Django) | http://localhost:8090 |
| Grafana | http://localhost:3000 (dashboard NIDH, NIDH pipeline (prototype)) |
| Prometheus | http://localhost:9090 |
| CockroachDB console | http://localhost:8081 |

## 5. Run load, check for loss, inject faults

```powershell
# clean start before an experiment (empties the data tables and cache, archives old logs)
powershell -ExecutionPolicy Bypass -File .\scripts\reset.ps1

# load (profiles: smoke, e1, burst, step, custom)
docker compose run --rm generator --profile e1

# Annex C check: waits for consumer lag 0, then Lost / Phantom / Duplicates
powershell -ExecutionPolicy Bypass -File .\scripts\reconcile.ps1

# fault from the Annex A2 menu, run in a second window while the load is running
powershell -ExecutionPolicy Bypass -File .\scripts\fault.ps1 -F 1

# durability test D1 (20 hard kills straight after the ACK)
powershell -ExecutionPolicy Bypass -File .\scripts\d1.ps1
```

The generator writes `results/sent.log`, `results/ack.log`, `results/latency.log` and a `summary_*.txt` file for every run. Reconcile writes `results/reconcile_*.txt` with the exact queries it used. The same commands are also in the `Makefile` (`make reset`, `make load-e1`, `make reconcile`, `make fault F=1`, `make d1`) for anyone with make.

| Fault | What `fault.ps1` does |
|---|---|
| F1 | hard kill database node crdb-2, start it again after 2 minutes |
| F2 | hard kill broker redpanda-2, start it again after 2 minutes |
| F3 | hard kill the processor, start it again after 30 seconds |
| F4 | 500 ms delay and 5% packet loss on traffic from the processor to the database nodes for 2 minutes (tc netem) |
| F5 | disconnect crdb-3 from the network for 2 minutes (partition), then reconnect it |
| F6 | restart api-1 (use during a burst run) |

## 6. How the pieces fit

| Component | Containers | Job |
|---|---|---|
| Ingestion API (FastAPI) | api-1, api-2 | Checks the device token and the batch shape (at most 500 records), rate limits each facility with a token bucket (429 with Retry-After), flags clock skew over 10 minutes, sends every record to Redpanda and answers 200 only after all of them are confirmed. If the brokers cannot confirm, it answers 503 and the tablet retries. |
| Message queue (Redpanda) | redpanda-1, 2, 3 | Topics `vax.records` (6 partitions), `sensor.readings` (3), `vax.rejects` (1), `vax.dlq` (1). |
| Processor | processor | Reads `vax.records` in batches, validates each record, stores valid ones and updates `district_coverage` in the same transaction, sends invalid ones to `vax.rejects` and broken ones to `vax.dlq` after 3 tries. Commits the offset only after the database commit. Writes mock next dose reminders. |
| Sensor consumer | sensor-consumer | Separate consumer group, topic and container (bulkhead). Merges readings into 5 minute windows and sends one mock SMS alert per sensor per window outside 2 to 8 °C. |
| Database (CockroachDB) | crdb-1, 2, 3 | Three nodes in zones a, b and c. Serializable transactions, Raft replication with 3 copies, a write needs 2 of 3. |
| Read API | inside api-1 and api-2 | `GET /v1/coverage` with an API key. A district officer only gets their own district (403 otherwise), a national analyst gets all districts with cursor pagination. Every read and every denial goes to `audit_log`. Answers are cached in Redis for 30 s, with the database as fallback. `GET /v1/public/summary` is public and cached 60 s. |
| Dashboard (Django) | dashboard | Shows coverage as a table. It has no database of its own and only calls the read API with the chosen mock user's key, so the role check and audit log still apply. |
| Cache | redis | Read cache only, never the source of truth. |
| Monitoring | prometheus, grafana | Throughput, errors, consumer lag, p50 / p95 / p99 latency, read latency, sensor alerts. |
| Load generator | generator (run on demand) | Synthetic records and sensor readings (Annex B), see section 5. |

## 7. Partitioning and consistency settings

* Records are keyed by `child_id`, so one child's records always go to the same partition and stay in order. Keying by child and not by district also means the hot district (20% of the load goes to D001) does not create a hot partition. In my E1 runs the 6 partitions were evenly filled.
* Producer: `acks=all` with idempotence on. Topics: replication factor 3 and `min.insync.replicas=2`. So the 200 OK means at least 2 of the 3 brokers have the record, and losing one broker cannot lose an acknowledged record.
* Processor: at least once delivery (offset committed after the database commit) plus idempotent writes (`record_id` is the primary key and `INSERT ... ON CONFLICT DO NOTHING`, and a unique constraint on child, vaccine and dose). Together this gives effectively once storage.
* Conflict policy: the first record committed for a child, vaccine and dose wins. A later record for the same dose is counted as `dup_dose` and not stored again.
* Database: replication factor 3 across zones a, b and c, serializable isolation, hash sharded index on district and time so writes for the hot district spread over several ranges.

## 8. Changes from my Milestone 1 design

| M1 design | Prototype | Why |
|---|---|---|
| TLS between all components | Insecure mode inside the Docker network, no internal TLS | Keeps the prototype simple to run on one laptop. Production would use TLS 1.3 on the public API, mutual TLS between services and the CockroachDB secure mode with certificates. |
| Separate ingestion and read services | Ingestion and read API are one FastAPI app, run as two instances | Fewer containers on a laptop. They are still separate routes and could be split later. |
| Change feed to update coverage tables | `district_coverage` is updated in the processor transaction | Same result with one less moving part, and the count can never drift from the records because both are written in one transaction. |
| Sensors through an MQTT gateway | The generator writes sensor readings straight to `sensor.readings` | No MQTT broker needed for the test. The topic, consumer group and container are still separate (bulkhead). |
| Object storage backups and a DR site | Not built | Out of scope for a single laptop. Described in the M1 DR plan. |
| Load balancer in front of the APIs | The generator sends to api-1 and api-2 in turn and fails over | Same failover behaviour without an extra container. |
| Dashboard | Django app that only calls the read API | Keeps role checks and audit in one place. |

Encryption at rest: the prototype stores data on Docker volumes without encryption. Production would use encrypted disks (for example cloud provider managed keys) plus CockroachDB encryption at rest, and the backups would be encrypted too.

## 9. Secure deletion (Annex B)

After the panel session, all generated data is removed with:

```powershell
docker compose down -v --rmi all
Remove-Item -Recurse -Force .\results\*
```

## 10. Repository layout

| Path | Contents |
|---|---|
| `api/` | Ingestion API, read API, rate limiter, schemas |
| `processor/` | Queue to database processor |
| `sensor_consumer/` | Fridge sensor windows and alerts |
| `sms_mock/` | Mock SMS gateway (writes to a log file) |
| `generator/` | Load generator and reconcile script |
| `dashboard/` | Django dashboard |
| `infra/` | Topic script, database schema, Prometheus and Grafana provisioning |
| `scripts/` | reset, reconcile, fault and D1 PowerShell scripts |
| `docs/m1-design/`, `docs/m2-tech-selection/` | Milestone 1 and 2 documents |
| `docs/m3-prototype/` | Prototype notes, demo commands and the [demo recording (Google Drive)](https://drive.google.com/file/d/1D9-aGdmp1PB7a9OowoFfcR797upYpfIx/view?usp=drive_link) |
| `docs/m4-experiments/` | Experiment results, sent and ack logs, reconcile reports |

## Declarations

* [CONTRIBUTIONS.md](CONTRIBUTIONS.md): declaration of individual authorship
* [THIRD_PARTY.md](THIRD_PARTY.md): third party images and libraries with licences
* [AI_USE_DECLARATION.md](AI_USE_DECLARATION.md): AI tools used and what I did with the output
