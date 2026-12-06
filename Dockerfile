# One image for all the Python services (API, processor, sensor consumer, generator).
# docker-compose.yml decides which program each container runs.
FROM python:3.12-slim

WORKDIR /app
COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt
# iproute2 gives the "tc" command, used only by fault F4 (network delay and loss on the processor)
RUN apt-get update && apt-get install -y --no-install-recommends iproute2 && rm -rf /var/lib/apt/lists/*

COPY api/ api/
COPY processor/ processor/
COPY sensor_consumer/ sensor_consumer/
COPY sms_mock/ sms_mock/
COPY generator/ generator/
COPY dashboard/ dashboard/

ENV PYTHONUNBUFFERED=1
