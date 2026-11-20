# NIDH Data Pipeline — DSC3219 Cloud and Distributed Systems

Individual project for DSC3219 (Advent 2026): designing, building and stress-testing a reliable cloud data pipeline for the National Immunisation Data Hub (NIDH).

> All data in this repository is **wholly synthetic** (identifiers prefixed `SYN-`), as required by Annex B. No real patient, caregiver or facility data is used.

## Repository layout

| Path | Contents | Milestone |
|---|---|---|
| `docs/m1-design/` | Design pack: data-flow, deployment, failure table, data model, capacity, ack point and DR | M1 |
| `docs/m2-tech-selection/` | Technology selection report, traceability matrix, cost model | M2 |
| `docs/m3-prototype/` | Prototype notes, departures from the M1 design, demo recording link | M3 |
| `docs/m4-experiments/` | Experiment log (E1–E6), scaling model, optimisation | M4 |
| `docs/m5-report/` | Final report and presentation | M5 |
| `services/` | Ingestion API, processor, sensor processor, read API, synthetic data generator | M3 |
| `infra/` | Docker Compose, configuration, self-signed certificates (not committed) | M3 |
| `experiments/` | Sent/ack logs and results (Annex C evidence) | M4 |
| `scripts/` | Fault injection, reconciliation and helper scripts | M3–M4 |

## Quick start

_To be completed in Milestone 3 — the whole pipeline must start from a single documented command._

```bash
cp .env.example .env
# single start command goes here
```

## Test environment

_Record the actual machine specification used (CPU cores, RAM, disk, OS, Docker version) and the chosen scale divisor k._

## Declarations

- [CONTRIBUTIONS.md](CONTRIBUTIONS.md) — declaration of individual authorship
- [THIRD_PARTY.md](THIRD_PARTY.md) — third-party code, images and licences
- [AI_USE_DECLARATION.md](AI_USE_DECLARATION.md) — AI tools used, purpose and what was done with the output
