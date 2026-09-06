#!/usr/bin/env bash
# Create NEW topics with explicit capacity/durability settings. Existing topics
# are never silently repartitioned: inspect and migrate their configs separately.
set -euo pipefail
BOOTSTRAP_SERVER=${BOOTSTRAP_SERVER:-localhost:9092}
PARTITIONS=${KAFKA_TOPIC_PARTITIONS:-3}
REPLICATION=${KAFKA_TOPIC_REPLICATION_FACTOR:-1}
MIN_ISR=${KAFKA_TOPIC_MIN_ISR:-1}
READY_TIMEOUT=${KAFKA_READY_TIMEOUT_SECONDS:-120}
TOPICS_BIN=${KAFKA_TOPICS_BIN:-/opt/kafka/bin/kafka-topics.sh}
if (( PARTITIONS < 1 || MIN_ISR < 1 || REPLICATION < MIN_ISR )); then
  echo 'Invalid partition/replication/min ISR configuration' >&2
  exit 1
fi
deadline=$((SECONDS + READY_TIMEOUT))
until "$TOPICS_BIN" --list --bootstrap-server "$BOOTSTRAP_SERVER" >/dev/null 2>&1; do
  if (( SECONDS >= deadline )); then echo 'Kafka readiness timeout' >&2; exit 1; fi
  sleep 2
done
for topic in urban-safety-alerts hot-violence-alerts-valid urban-safety-quarantine hot-violence-frames-uploaded frame-extraction-dlq; do
  "$TOPICS_BIN" --create --if-not-exists --topic "$topic" \
    --bootstrap-server "$BOOTSTRAP_SERVER" --partitions "$PARTITIONS" \
    --replication-factor "$REPLICATION" --config "min.insync.replicas=$MIN_ISR" \
    --config cleanup.policy=delete --config "retention.ms=${KAFKA_TOPIC_RETENTION_MS:-259200000}"
done
"$TOPICS_BIN" --describe --bootstrap-server "$BOOTSTRAP_SERVER"
