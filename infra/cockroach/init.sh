#!/bin/bash
# Initialises the 3-node cluster (only the first time) and loads the schema.
set -e
until cockroach sql --insecure --host=crdb-1 -e "select 1" >/dev/null 2>&1; do
  cockroach init --insecure --host=crdb-1 2>/dev/null && echo "cluster initialised" || true
  echo "waiting for the cluster..."
  sleep 3
done
cockroach sql --insecure --host=crdb-1 -f /scripts/schema.sql
echo "schema loaded"
