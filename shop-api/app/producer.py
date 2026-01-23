import json
import logging
from decimal import Decimal
from datetime import datetime
from typing import Any, Optional

from confluent_kafka import Producer
from confluent_kafka.serialization import StringSerializer
from confluent_kafka.schema_registry import SchemaRegistryClient
from confluent_kafka.schema_registry.avro import AvroSerializer

from app.config import settings

logger = logging.getLogger(__name__)


class DecimalEncoder(json.JSONEncoder):
    def default(self, obj):
        if isinstance(obj, Decimal):
            return float(obj)
        if isinstance(obj, datetime):
            return int(obj.timestamp() * 1000)
        return super().default(obj)


def decimal_to_bytes(value: Decimal, precision: int = 10, scale: int = 2) -> bytes:
    scaled_value = int(value * (10 ** scale))
    byte_length = (scaled_value.bit_length() + 8) // 8
    return scaled_value.to_bytes(byte_length, byteorder='big', signed=True)


class KafkaProducer:
    def __init__(self):
        self._producer: Optional[Producer] = None
        self._schema_registry_client: Optional[SchemaRegistryClient] = None
        self._string_serializer = StringSerializer('utf_8')

    def _get_producer(self) -> Producer:
        if self._producer is None:
            conf = {
                'bootstrap.servers': settings.kafka_bootstrap_servers,
                'client.id': 'shop-api-producer',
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

    def _prepare_product_event(self, event_data: dict) -> dict:
        product = event_data['product']
        return {
            'event_id': event_data['event_id'],
            'event_type': event_data['event_type'],
            'product': {
                'id': product['id'],
                'name': product['name'],
                'description': product.get('description'),
                'price': decimal_to_bytes(Decimal(str(product['price']))),
                'category': product.get('category'),
                'stock': product.get('stock', 0),
                'created_at': int(datetime.fromisoformat(product['created_at'].replace('Z', '+00:00')).timestamp() * 1000) if isinstance(product['created_at'], str) else int(product['created_at'].timestamp() * 1000),
                'updated_at': int(datetime.fromisoformat(product['updated_at'].replace('Z', '+00:00')).timestamp() * 1000) if isinstance(product['updated_at'], str) else int(product['updated_at'].timestamp() * 1000),
            },
            'timestamp': int(datetime.fromisoformat(event_data['timestamp'].replace('Z', '+00:00')).timestamp() * 1000) if isinstance(event_data['timestamp'], str) else int(event_data['timestamp'].timestamp() * 1000),
        }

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

    def produce_product_event(self, event_data: dict):
        self.produce_json(
            topic=settings.topic_products,
            key=event_data['product']['id'],
            value=event_data
        )

    def produce_inventory_event(self, event_data: dict):
        self.produce_json(
            topic=settings.topic_inventory,
            key=event_data['product_id'],
            value=event_data
        )

    def close(self):
        if self._producer is not None:
            self._producer.flush()
            logger.info("Kafka producer closed")


kafka_producer = KafkaProducer()
