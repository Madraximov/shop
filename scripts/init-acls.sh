#!/bin/bash

# Initialize SCRAM users and ACLs for Kafka
# This script should be run after Kafka brokers are up

set -e

BOOTSTRAP_SERVER="broker-1:29092"
KAFKA_OPTS="--command-config /etc/kafka/secrets/admin.properties"

echo "=== Waiting for Kafka to be ready ==="
sleep 15

echo "=== Creating SCRAM users ==="

# Create admin user (already in JAAS, but adding to ZK)
kafka-configs --bootstrap-server ${BOOTSTRAP_SERVER} ${KAFKA_OPTS} \
    --alter --add-config 'SCRAM-SHA-512=[password=admin-secret]' \
    --entity-type users --entity-name admin

# Create shop-producer user
kafka-configs --bootstrap-server ${BOOTSTRAP_SERVER} ${KAFKA_OPTS} \
    --alter --add-config 'SCRAM-SHA-512=[password=shop-producer-secret]' \
    --entity-type users --entity-name shop-producer

# Create client-producer user
kafka-configs --bootstrap-server ${BOOTSTRAP_SERVER} ${KAFKA_OPTS} \
    --alter --add-config 'SCRAM-SHA-512=[password=client-producer-secret]' \
    --entity-type users --entity-name client-producer

echo "=== Creating topics ==="
kafka-topics --bootstrap-server ${BOOTSTRAP_SERVER} ${KAFKA_OPTS} \
    --create --if-not-exists --topic shop.products --replication-factor 3 --partitions 3

kafka-topics --bootstrap-server ${BOOTSTRAP_SERVER} ${KAFKA_OPTS} \
    --create --if-not-exists --topic shop.inventory --replication-factor 3 --partitions 3

kafka-topics --bootstrap-server ${BOOTSTRAP_SERVER} ${KAFKA_OPTS} \
    --create --if-not-exists --topic client.customers --replication-factor 3 --partitions 3

kafka-topics --bootstrap-server ${BOOTSTRAP_SERVER} ${KAFKA_OPTS} \
    --create --if-not-exists --topic client.orders --replication-factor 3 --partitions 3

echo "=== Setting up ACLs ==="

# ACLs for shop-producer - can only write to shop.* topics
kafka-acls --bootstrap-server ${BOOTSTRAP_SERVER} ${KAFKA_OPTS} \
    --add --allow-principal User:shop-producer \
    --producer --topic shop.products

kafka-acls --bootstrap-server ${BOOTSTRAP_SERVER} ${KAFKA_OPTS} \
    --add --allow-principal User:shop-producer \
    --producer --topic shop.inventory

# ACLs for client-producer - can only write to client.* topics
kafka-acls --bootstrap-server ${BOOTSTRAP_SERVER} ${KAFKA_OPTS} \
    --add --allow-principal User:client-producer \
    --producer --topic client.customers

kafka-acls --bootstrap-server ${BOOTSTRAP_SERVER} ${KAFKA_OPTS} \
    --add --allow-principal User:client-producer \
    --producer --topic client.orders

# Admin user has full access (super user configured in broker)

echo "=== Listing ACLs ==="
kafka-acls --bootstrap-server ${BOOTSTRAP_SERVER} ${KAFKA_OPTS} --list

echo "=== Listing topics ==="
kafka-topics --bootstrap-server ${BOOTSTRAP_SERVER} ${KAFKA_OPTS} --list

echo "=== ACL initialization complete! ==="
