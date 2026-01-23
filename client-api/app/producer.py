import json
import logging
from decimal import Decimal
from datetime import datetime
from typing import Optional

from confluent_kafka import Producer
from confluent_kafka.serialization import StringSerializer
from confluent_kafka.schema_registry import SchemaRegistryClient

from app.config import settings

logger = logging.getLogger(__name__)


class DecimalEncoder(json.JSONEncoder):
    def default(self, obj):
        if isinstance(obj, Decimal):
            return float(obj)
        if isinstance(obj, datetime):
            return int(obj.timestamp() * 1000)
        return super().default(obj)


class KafkaProducer:
    def __init__(self):
        self._producer: Optional[Producer] = None
        self._schema_registry_client: Optional[SchemaRegistryClient] = None
        self._string_serializer = StringSerializer('utf_8')

    def _get_producer(self) -> Producer:
        if self._producer is None:
            conf = {
                'bootstrap.servers': settings.kafka_bootstrap_servers,
                'client.id': 'client-api-producer',
                'acks': 'all',
                'retries': 3,
                'retry.backoff.ms': 1000,
            }

            # Add security configuration if enabled
            if settings.kafka_security_protocol != "PLAINTEXT":
                conf['security.protocol'] = settings.kafka_security_protocol

                # SASL configuration
                if settings.kafka_sasl_mechanism:
                    conf['sasl.mechanism'] = settings.kafka_sasl_mechanism
                    if settings.kafka_sasl_username and settings.kafka_sasl_password:
                        conf['sasl.username'] = settings.kafka_sasl_username
                        conf['sasl.password'] = settings.kafka_sasl_password

                # SSL configuration
                if settings.kafka_ssl_truststore_location:
                    conf['ssl.ca.location'] = settings.kafka_ssl_truststore_location
                if settings.kafka_ssl_keystore_location:
                    conf['ssl.certificate.location'] = settings.kafka_ssl_keystore_location
                    conf['ssl.key.location'] = settings.kafka_ssl_keystore_location

            self._producer = Producer(conf)
            logger.info(f"Kafka producer initialized with servers: {settings.kafka_bootstrap_servers}")
        return self._producer

    def _get_schema_registry_client(self) -> SchemaRegistryClient:
        if self._schema_registry_client is None:
            conf = {'url': settings.schema_registry_url}
            self._schema_registry_client = SchemaRegistryClient(conf)
            logger.info(f"Schema Registry client initialized: {settings.schema_registry_url}")
        return self._schema_registry_client

    def _delivery_report(self, err, msg):
        if err is not None:
            logger.error(f"Message delivery failed: {err}")
        else:
            logger.info(f"Message delivered to {msg.topic()} [{msg.partition()}] at offset {msg.offset()}")

    def produce_json(self, topic: str, key: str, value: dict):
        producer = self._get_producer()

        value_json = json.dumps(value, cls=DecimalEncoder)

        producer.produce(
            topic=topic,
            key=self._string_serializer(key),
            value=value_json.encode('utf-8'),
            callback=self._delivery_report
        )
        producer.flush()
        logger.info(f"Produced message to topic {topic} with key {key}")

    def produce_customer_event(self, event_data: dict):
        self.produce_json(
            topic=settings.topic_customers,
            key=event_data['customer']['id'],
            value=event_data
        )

    def produce_order_event(self, event_data: dict):
        self.produce_json(
            topic=settings.topic_orders,
            key=event_data['order']['id'],
            value=event_data
        )

    def close(self):
        if self._producer is not None:
            self._producer.flush()
            logger.info("Kafka producer closed")


kafka_producer = KafkaProducer()
