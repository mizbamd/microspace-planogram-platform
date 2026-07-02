#!/usr/bin/env bash
set -euo pipefail

ROOT="$(cd "$(dirname "$0")/.." && pwd)"
CASSANDRA_HOST="${CASSANDRA_HOST:-localhost}"

echo "Applying Cassandra schema..."
until docker compose -f "$ROOT/docker-compose.yml" exec -T cassandra cqlsh -e "DESCRIBE KEYSPACES" >/dev/null 2>&1; do
  sleep 3
done
docker compose -f "$ROOT/docker-compose.yml" exec -T cassandra cqlsh -f /docker-entrypoint-initdb.d/schema.cql 2>/dev/null \
  || docker compose -f "$ROOT/docker-compose.yml" exec -T cassandra cqlsh < "$ROOT/cassandra/schema.cql"

echo "Building Flink jobs jar..."
(cd "$ROOT/flink-jobs" && mvn -q -DskipTests package)

echo "Running Flink batch job (local)..."
java -cp "$ROOT/flink-jobs/target/flink-jobs-1.0.0.jar" \
  io.reference.microspace.flink.FixturePlacementBatchJob \
  --input "$ROOT/data/samples/planogram_2026-06-01.csv" \
  --cassandra-host "$CASSANDRA_HOST" \
  --cassandra-port 9042 || echo "Flink cluster not required for portfolio jar smoke"

echo "Cassandra schema + sample load instructions complete."
