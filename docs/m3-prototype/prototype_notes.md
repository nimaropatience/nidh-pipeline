# Milestone 3 Prototype Notes

Nimaro Patience, S24B38/029.

## Demo recording

Recording of the prototype demo (tag `m3-prototype`): [watch on Google Drive](https://drive.google.com/file/d/1D9-aGdmp1PB7a9OowoFfcR797upYpfIx/view?usp=drive_link) (file name `Nimaro Patience-m3prototype.mp4`).

Demo commands I followed are in [demo_script.txt](demo_script.txt).

## How to run

See the main [README](../../README.md): one command (`docker compose up -d --build`), then the health checks in section 4.

## What I tested while building it

| Test | How | Result |
|---|---|---|
| All containers healthy | `docker compose ps`, `rpk cluster health`, `cockroach node status` | All up, Redpanda healthy, 3 database nodes live |
| Ingestion and ack point | `python -m api.try_batch` | 200 OK only after the brokers confirmed, records keyed by child_id, the 45 minute clock skew record got `skew_flag` |
| Processor | records in, then counts in the database | Valid records stored and coverage counted, the poison message went to `vax.dlq` |
| Sensor alerts | `python -m sensor_consumer.try_readings` | Reading of 11.5 °C gave one fridge alert in `results/sms_mock.log` |
| Read path and roles | dashboard and `/v1/coverage` | Officer sees own district (200), other district 403, analyst sees all, no key 401, every read and denial in `audit_log` |
| Replay (at least once plus idempotent) | `rpk group seek vax-processor --to start` | All 7 messages read again: `stored=0 dup=6 dlq=1`, record count stayed 6 |
| Generator and reconcile | smoke run, then `reconcile.ps1` | 1200 sent and acked, 1188 stored plus 12 rejected on purpose, lost 0, phantom 0, duplicates 0 |

## Problems I hit and how they were fixed

* The processor crashed after a replay with "No offset stored". It now commits the exact offsets of each batch (last offset plus 1 per partition) after the database commit.
* My first generator sent tiny batches every 5 seconds and could not keep up with 61 records per second. Tablets now sync every 30 seconds with 32 senders, which held 61 records per second.
* Docker Desktop lost its DNS once (`no such host` for auth.docker.io) and was fixed by restarting Docker Desktop.
* After many resets, the database nodes stayed busy with background clean up (about 20 to 50% CPU while idle), which slowed one fault run. I now check `docker stats` before a run.

## Departures from the M1 design

Listed in section 8 of the [README](../../README.md).
