# Contributions (Declaration of Individual Authorship)

**Course:** DSC3219 Cloud and Distributed Systems (Advent 2026)
**Student name:** Nimaro Patience
**Registration number:** S24B38/029
**Access number:** _[fill in]_

## Declaration

I declare that the work in this repository is my own individual work, except where third party material is listed in [THIRD_PARTY.md](THIRD_PARTY.md) and AI assistance is declared in [AI_USE_DECLARATION.md](AI_USE_DECLARATION.md). I have not shared code with, or received code from, other students.

## Contribution log

_Draft: I need to check every line and change anything that is not exactly what I did._

| Date | Milestone | Component / file | What I did |
|---|---|---|---|
| 2026-11-18 to 2026-11-23 | M1 | `docs/m1-design/` | Chose the overall design (queue between ingestion and database, ack point after broker confirmation, 3 zones), reviewed and corrected the diagrams, data model, failure table, capacity and DR calculations, wrote and edited the justification |
| 2026-11-23 to 2026-11-25 | M2 | `docs/m2-tech-selection/` | Chose Redpanda, CockroachDB, FastAPI and Redis, checked the comparison and cost model, edited the report |
| 2026-11-23 to 2026-11-29 | M3 | whole prototype | Set up Docker Desktop and ran every component on my laptop, tested each step (health, ingestion, processor, sensor alerts, read path and roles, audit log, replay), reported every error I hit and checked each fix before moving on |
| 2026-11-29 | M3 | `dashboard/` | Asked for the dashboard to be rebuilt in Django and HTML, tested the officer, analyst and public views and the 403 case |
| 2026-11-29 | M3 / M4 | `generator/`, `scripts/` | Ran the smoke test, three E1 baseline runs, the D1 durability test and faults F1, F2 and F3, saved the logs and reconcile reports in `docs/m4-experiments/` |

**Signature:** ____________________  **Date:** ____________
