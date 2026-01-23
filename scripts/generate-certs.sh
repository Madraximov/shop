#!/bin/bash

# SSL Certificate Generation Script for Kafka with TLS
# This script generates CA, broker, and client certificates

set -e

CERTS_DIR="./secrets/certs"
PASSWORD="kafka-secret"
VALIDITY_DAYS=365

# Broker hostnames
BROKERS=("broker-1" "broker-2" "broker-3")

# Client names
CLIENTS=("shop-producer" "client-producer" "admin")

echo "=== Creating directories ==="
mkdir -p ${CERTS_DIR}

echo "=== Generating CA ==="
# Generate CA key and certificate
openssl req -new -x509 -keyout ${CERTS_DIR}/ca-key.pem -out ${CERTS_DIR}/ca-cert.pem -days ${VALIDITY_DAYS} \
    -subj "/CN=Kafka-CA/O=Shop/L=Tashkent/C=UZ" \
    -passout pass:${PASSWORD}

echo "=== Generating broker certificates ==="
for BROKER in "${BROKERS[@]}"; do
    echo "Generating certificate for ${BROKER}..."

    # Create keystore
    keytool -genkey -noprompt \
        -alias ${BROKER} \
        -dname "CN=${BROKER},O=Shop,L=Tashkent,C=UZ" \
        -ext "SAN=DNS:${BROKER},DNS:localhost" \
        -keystore ${CERTS_DIR}/${BROKER}.keystore.jks \
        -keyalg RSA \
        -storepass ${PASSWORD} \
        -keypass ${PASSWORD} \
        -validity ${VALIDITY_DAYS}

    # Create CSR
    keytool -keystore ${CERTS_DIR}/${BROKER}.keystore.jks \
        -alias ${BROKER} \
        -certreq \
        -file ${CERTS_DIR}/${BROKER}.csr \
        -storepass ${PASSWORD} \
        -keypass ${PASSWORD} \
        -ext "SAN=DNS:${BROKER},DNS:localhost"

    # Create extension file for SAN
    cat > ${CERTS_DIR}/${BROKER}.ext << EOF
subjectAltName=DNS:${BROKER},DNS:localhost
EOF

    # Sign certificate with CA
    openssl x509 -req \
        -CA ${CERTS_DIR}/ca-cert.pem \
        -CAkey ${CERTS_DIR}/ca-key.pem \
        -in ${CERTS_DIR}/${BROKER}.csr \
        -out ${CERTS_DIR}/${BROKER}-signed.pem \
        -days ${VALIDITY_DAYS} \
        -CAcreateserial \
        -passin pass:${PASSWORD} \
        -extfile ${CERTS_DIR}/${BROKER}.ext

    # Import CA certificate into keystore
    keytool -keystore ${CERTS_DIR}/${BROKER}.keystore.jks \
        -alias CARoot \
        -import \
        -file ${CERTS_DIR}/ca-cert.pem \
        -storepass ${PASSWORD} \
        -noprompt

    # Import signed certificate into keystore
    keytool -keystore ${CERTS_DIR}/${BROKER}.keystore.jks \
        -alias ${BROKER} \
        -import \
        -file ${CERTS_DIR}/${BROKER}-signed.pem \
        -storepass ${PASSWORD} \
        -noprompt

    # Create truststore with CA certificate
    keytool -keystore ${CERTS_DIR}/${BROKER}.truststore.jks \
        -alias CARoot \
        -import \
        -file ${CERTS_DIR}/ca-cert.pem \
        -storepass ${PASSWORD} \
        -noprompt

    echo "Certificate for ${BROKER} created successfully!"
done

echo "=== Creating common truststore for clients ==="
keytool -keystore ${CERTS_DIR}/client.truststore.jks \
    -alias CARoot \
    -import \
    -file ${CERTS_DIR}/ca-cert.pem \
    -storepass ${PASSWORD} \
    -noprompt

echo "=== Generating client certificates ==="
for CLIENT in "${CLIENTS[@]}"; do
    echo "Generating certificate for ${CLIENT}..."

    # Create client keystore
    keytool -genkey -noprompt \
        -alias ${CLIENT} \
        -dname "CN=${CLIENT},O=Shop,L=Tashkent,C=UZ" \
        -keystore ${CERTS_DIR}/${CLIENT}.keystore.jks \
        -keyalg RSA \
        -storepass ${PASSWORD} \
        -keypass ${PASSWORD} \
        -validity ${VALIDITY_DAYS}

    # Create CSR
    keytool -keystore ${CERTS_DIR}/${CLIENT}.keystore.jks \
        -alias ${CLIENT} \
        -certreq \
        -file ${CERTS_DIR}/${CLIENT}.csr \
        -storepass ${PASSWORD} \
        -keypass ${PASSWORD}

    # Sign certificate with CA
    openssl x509 -req \
        -CA ${CERTS_DIR}/ca-cert.pem \
        -CAkey ${CERTS_DIR}/ca-key.pem \
        -in ${CERTS_DIR}/${CLIENT}.csr \
        -out ${CERTS_DIR}/${CLIENT}-signed.pem \
        -days ${VALIDITY_DAYS} \
        -CAcreateserial \
        -passin pass:${PASSWORD}

    # Import CA certificate into keystore
    keytool -keystore ${CERTS_DIR}/${CLIENT}.keystore.jks \
        -alias CARoot \
        -import \
        -file ${CERTS_DIR}/ca-cert.pem \
        -storepass ${PASSWORD} \
        -noprompt

    # Import signed certificate into keystore
    keytool -keystore ${CERTS_DIR}/${CLIENT}.keystore.jks \
        -alias ${CLIENT} \
        -import \
        -file ${CERTS_DIR}/${CLIENT}-signed.pem \
        -storepass ${PASSWORD} \
        -noprompt

    echo "Certificate for ${CLIENT} created successfully!"
done

echo "=== Creating credentials file ==="
echo ${PASSWORD} > ${CERTS_DIR}/credentials
chmod 600 ${CERTS_DIR}/credentials

echo "=== Cleanup temporary files ==="
rm -f ${CERTS_DIR}/*.csr ${CERTS_DIR}/*.ext ${CERTS_DIR}/*.srl

echo ""
echo "=== Certificate generation complete! ==="
echo "Certificates are stored in: ${CERTS_DIR}"
echo "Password for all keystores/truststores: ${PASSWORD}"
echo ""
echo "Generated files:"
ls -la ${CERTS_DIR}/
