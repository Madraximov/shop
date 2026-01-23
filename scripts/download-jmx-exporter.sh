#!/bin/bash

# Download JMX Prometheus JavaAgent for Kafka monitoring

set -e

JMX_EXPORTER_VERSION="0.19.0"
JMX_EXPORTER_DIR="./monitoring/jmx-exporter"
JMX_EXPORTER_JAR="jmx_prometheus_javaagent.jar"

echo "=== Downloading JMX Prometheus JavaAgent v${JMX_EXPORTER_VERSION} ==="

mkdir -p ${JMX_EXPORTER_DIR}

curl -L -o ${JMX_EXPORTER_DIR}/${JMX_EXPORTER_JAR} \
    "https://repo1.maven.org/maven2/io/prometheus/jmx/jmx_prometheus_javaagent/${JMX_EXPORTER_VERSION}/jmx_prometheus_javaagent-${JMX_EXPORTER_VERSION}.jar"

echo "=== JMX Exporter downloaded to ${JMX_EXPORTER_DIR}/${JMX_EXPORTER_JAR} ==="
ls -la ${JMX_EXPORTER_DIR}/
