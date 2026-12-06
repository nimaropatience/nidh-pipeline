#!/bin/bash
# Creates the four topics (same names as the M1 data-flow diagram). Every topic has 3 replicas (one per broker) and
# min.insync.replicas=2, so a write with acks=all needs 2 copies before it is confirmed.
set -e
B="redpanda-1:9092,redpanda-2:9092,redpanda-3:9092"

make_topic () {   # name partitions retention_ms
  if rpk topic describe "$1" -X brokers=$B >/dev/null 2>&1; then
    echo "topic $1 already exists"
  else
    rpk topic create "$1" -p "$2" -r 3 -c min.insync.replicas=2 -c retention.ms="$3" -X brokers=$B
  fi
}

make_topic vax.records      6 604800000   # vaccination records, 7 days
make_topic sensor.readings  3 259200000   # fridge sensors, 3 days, separate lane
make_topic vax.rejects      1 2592000000  # invalid records (schema / range), 30 days
make_topic vax.dlq          1 2592000000  # poison messages after 3 failed attempts, 30 days

rpk topic list -X brokers=$B
echo "topics ready"
