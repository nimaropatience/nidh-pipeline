# Third Party Material

Every third party container image and library used in this project, with its source and licence (Section C6). I did not copy code from other projects. The versions are the ones pinned in `docker-compose.yml` and `requirements.txt`.

## Container images

| Name | Version | Source | Licence | Where used |
|---|---|---|---|---|
| Redpanda | v26.2.6 | https://github.com/redpanda-data/redpanda | Source available (Redpanda Community Edition, BSL based licence). Free to use, not allowed to resell as a streaming service. | Message queue (redpanda-1, 2, 3) |
| CockroachDB | v26.2.12 | https://github.com/cockroachdb/cockroach | Source available (CockroachDB Software License). Free tier covers students and academic use. | Database (crdb-1, 2, 3) |
| Redis | 8-alpine | https://github.com/redis/redis | Redis 8 is offered under AGPLv3, RSALv2 or SSPLv1 (user's choice) | Read cache |
| Prometheus | latest (version shown by `docker compose images`) | https://github.com/prometheus/prometheus | Apache 2.0 | Metrics |
| Grafana | latest (version shown by `docker compose images`) | https://github.com/grafana/grafana | AGPLv3 | Monitoring dashboard |
| Python | 3.12-slim (Debian based) | https://hub.docker.com/_/python | PSF License (Python), Debian packages under their own free licences | Base image for all my Python services |
| iproute2 (tc) | Debian package in the base image | https://wiki.linuxfoundation.org/networking/iproute2 | GPLv2 | Fault F4 only (network delay and loss) |

## Python libraries

| Name | Version | Source | Licence | Where used |
|---|---|---|---|---|
| FastAPI | 0.115.6 | https://github.com/fastapi/fastapi | MIT | Ingestion and read API |
| Uvicorn | 0.32.1 | https://github.com/encode/uvicorn | BSD 3 Clause | API server |
| Pydantic | 2.10.3 | https://github.com/pydantic/pydantic | MIT | Request validation |
| confluent-kafka (with librdkafka) | 2.6.1 | https://github.com/confluentinc/confluent-kafka-python | Apache 2.0 (librdkafka is BSD 2 Clause) | Producer and consumers |
| prometheus-client | 0.21.1 | https://github.com/prometheus/client_python | Apache 2.0 | Metrics endpoints |
| psycopg (binary) | 3.2.3 | https://github.com/psycopg/psycopg | LGPLv3 | Database driver |
| psycopg-pool | 3.2.4 | https://github.com/psycopg/psycopg | LGPLv3 | Connection pool (read API) |
| redis (redis-py) | 5.2.1 | https://github.com/redis/redis-py | MIT | Cache client |
| requests | 2.32.3 | https://github.com/psf/requests | Apache 2.0 | Generator and dashboard HTTP calls |
| Django | 5.1.4 | https://github.com/django/django | BSD 3 Clause | Dashboard |

## Notes

* CockroachDB and Redpanda are not open source in the OSI sense. They are source available with free terms that cover this coursework. For production the Ministry would need to check the licence terms (or buy a licence) before using them.
* No third party templates or configuration files were copied. The Grafana dashboard JSON, the Prometheus config and the database schema were written for this project.
