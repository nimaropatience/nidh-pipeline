# Contributions (Declaration of Individual Authorship)

**Course:** DSC3219 Cloud and Distributed Systems (Advent 2026)
**Student name:** Nimaro Patience
**Registration number:** S24B38/029
**Access number:** _[fill in]_

## Declaration

I declare that the work in this repository is my own individual work, except where third party material is listed in [THIRD_PARTY.md](THIRD_PARTY.md) and AI assistance is declared in [AI_USE_DECLARATION.md](AI_USE_DECLARATION.md). I have not shared code with, or received code from, other students.

## Contribution log

| Date | Milestone | Component / file | What I did |
|---|---|---|---|
| 2026-11-18 to 2026-11-23 | M1 | `docs/m1-design/` | Chose the overall design (queue between ingestion and database, ack point after broker confirmation, 3 zones), reviewed and corrected the diagrams, data model, failure table, capacity and DR calculations, wrote and edited the justification |
| 2026-11-23 to 2026-11-25 | M2 | `docs/m2-tech-selection/` | Chose Redpanda, CockroachDB, FastAPI and Redis, checked the comparison and cost model, edited the report |
| 2026-11-23 to 2026-11-29 | M3 | whole prototype | Set up Docker Desktop and ran every component on my laptop, tested each step (health, ingestion, processor, sensor alerts, read path and roles, audit log, replay), reported every error I hit and checked each fix before moving on |
| 2026-11-29 | M3 | `dashboard/` | Asked for the dashboard to be rebuilt in Django and HTML, tested the officer, analyst and public views and the 403 case |
| 2026-11-29 | M3 / M4 | `generator/`, `scripts/` | Ran the smoke test, three E1 baseline runs, the D1 durability test and faults F1, F2 and F3, saved the logs and reconcile reports in `docs/m4-experiments/` |
| 2026-11-30 to 2026-12-01 | M4 | `docs/m4-experiments/` | Ran E1 (three runs), E2 burst and step, E3 concurrent reads (before and after the licence repair, then with separate read containers), E5 rolling restart and E6 duplicates and conflicts. Saved the sent and ack logs and the reconcile output for every run, and wrote the experiment log |
| 2026-12-01 to 2026-12-06 | M4 | `scripts/fault.ps1`, `scripts/d1.ps1`, `scripts/rolling.ps1` | Ran D1 (20 hard kills after the ACK) and faults F1, F2, F3 and F5, read Grafana, `rpk` and `cockroach node status` to see detection, and recorded detection and recovery times in the log |
| 2026-12-01 | M4 | `docs/m4-experiments/optimisation.md`, `scaling_model.md` | Applied the separate read containers change, re-measured, and reported honestly that it did not improve results (one run lost 1,107 acknowledgements, cause not proven). Wrote the scaling model from my measured per node numbers |
| 2026-12-02 to 2026-12-06 | M3 | `scripts/cloud-demo.ps1`, `docs/m3-prototype/` | Prepared and rehearsed the demo commands, recorded the 5 minute prototype demo (tablets to API, acknowledgement after broker confirmation, Grafana, reconcile, killing a broker, mock SMS and the audit log) and added it to the repository |
| 2026-12-06 | M3 / repo | whole repository | Pushed the prototype and the M4 evidence to this repository and updated the README and declarations to match what I ran |

**Signature:** ____________________  **Date:** ____________
