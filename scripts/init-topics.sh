#!/bin/bash

set -e

BOOTSTRAP_SERVER="${KAFKA_BOOTSTRAP_SERVER:-localhost:9092}"
REPLICATION_FACTOR="${REPLICATION_FACTOR:-3}"
PARTITIONS="${PARTITIONS:-3}"

echo "Waiting for Kafka to be ready..."
sleep 5

MAX_RETRIES=30
RETRY_COUNT=0

while ! kafka-broker-api-versions --bootstrap-server "$BOOTSTRAP_SERVER" > /dev/null 2>&1; do
    RETRY_COUNT=$((RETRY_COUNT + 1))
    if [ $RETRY_COUNT -ge $MAX_RETRIES ]; then
        echo "Error: Kafka is not available after $MAX_RETRIES attempts"
        exit 1
    fi
    echo "Waiting for Kafka... (attempt $RETRY_COUNT/$MAX_RETRIES)"
    sleep 2
done

echo "Kafka is ready!"

TOPICS=(
    "shop.products"
    "shop.inventory"
    "client.customers"
    "client.orders"
)

for TOPIC in "${TOPICS[@]}"; do
    echo "Creating topic: $TOPIC"
    kafka-topics --bootstrap-server "$BOOTSTRAP_SERVER" \
        --create \
        --if-not-exists \
        --topic "$TOPIC" \
        --replication-factor "$REPLICATION_FACTOR" \
        --partitions "$PARTITIONS" \
        --config min.insync.replicas=2 \
        --config retention.ms=604800000 \
        --config cleanup.policy=delete

    if [ $? -eq 0 ]; then
        echo "Topic $TOPIC created successfully"
    else
        echo "Failed to create topic $TOPIC"
    fi
done

echo ""
echo "=== Topic List ==="
kafka-topics --bootstrap-server "$BOOTSTRAP_SERVER" --list

echo ""
echo "=== Topic Details ==="
for TOPIC in "${TOPICS[@]}"; do
    echo "--- $TOPIC ---"
    kafka-topics --bootstrap-server "$BOOTSTRAP_SERVER" --describe --topic "$TOPIC"
    echo ""
done

echo "Topic initialization complete!"
