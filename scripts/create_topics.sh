#!/usr/bin/env bash
set -e

KAFKA_CONTAINER=$(docker compose ps -q kafka 2>/dev/null || true)
if [ -z "$KAFKA_CONTAINER" ]; then
  KAFKA_CONTAINER=$(docker ps -q --filter "name=kafka" | head -1)
fi
if [ -z "$KAFKA_CONTAINER" ]; then
  echo "error: no kafka container found"
  exit 1
fi

BROKER="${BROKER:-localhost:9092}"

for topic in transactions scored_transactions; do
  docker exec "$KAFKA_CONTAINER" kafka-topics --bootstrap-server "$BROKER" \
    --create --if-not-exists --topic "$topic" --partitions 8 --replication-factor 1
done

echo "Topics:"
docker exec "$KAFKA_CONTAINER" kafka-topics --bootstrap-server "$BROKER" --list
