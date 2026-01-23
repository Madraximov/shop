"""
Filter Service - Filters forbidden products from the shop.products topic
and writes allowed products to shop.products.filtered topic.
"""
import os
import json
import logging
from confluent_kafka import Consumer, Producer, KafkaError

logging.basicConfig(level=logging.INFO)
logger = logging.getLogger(__name__)

# Forbidden products list (can be loaded from external source)
FORBIDDEN_KEYWORDS = [
    "запрещённый",
    "запрещенный",
    "нелегальный",
    "контрафакт",
    "поддельный",
    "опасный",
    "weapon",
    "illegal",
    "contraband",
    "forbidden"
]

FORBIDDEN_CATEGORIES = [
    "weapons",
    "drugs",
    "tobacco",
    "alcohol_unlicensed",
    "оружие",
    "наркотики",
    "контрафакт"
]


def is_forbidden(product: dict) -> bool:
    """Check if product is forbidden based on name, description, or category."""
    name = (product.get("name") or "").lower()
    description = (product.get("description") or "").lower()
    category = (product.get("category") or "").lower()

    # Check forbidden keywords in name and description
    for keyword in FORBIDDEN_KEYWORDS:
        if keyword in name or keyword in description:
            logger.warning(f"Product '{product.get('name')}' blocked: contains forbidden keyword '{keyword}'")
            return True

    # Check forbidden categories
    for forbidden_cat in FORBIDDEN_CATEGORIES:
        if forbidden_cat in category:
            logger.warning(f"Product '{product.get('name')}' blocked: forbidden category '{category}'")
            return True

    return False


def create_consumer():
    """Create Kafka consumer with SASL authentication."""
    config = {
        'bootstrap.servers': os.environ.get('KAFKA_BOOTSTRAP_SERVERS', 'localhost:9092'),
        'group.id': 'filter-group',
        'auto.offset.reset': 'earliest',
        'enable.auto.commit': True,
    }

    # Add SASL configuration if specified
    if os.environ.get('KAFKA_SECURITY_PROTOCOL'):
        config.update({
            'security.protocol': os.environ.get('KAFKA_SECURITY_PROTOCOL', 'SASL_PLAINTEXT'),
            'sasl.mechanism': os.environ.get('KAFKA_SASL_MECHANISM', 'SCRAM-SHA-512'),
            'sasl.username': os.environ.get('KAFKA_SASL_USERNAME', ''),
            'sasl.password': os.environ.get('KAFKA_SASL_PASSWORD', ''),
        })

    return Consumer(config)


def create_producer():
    """Create Kafka producer with SASL authentication."""
    config = {
        'bootstrap.servers': os.environ.get('KAFKA_BOOTSTRAP_SERVERS', 'localhost:9092'),
    }

    # Add SASL configuration if specified
    if os.environ.get('KAFKA_SECURITY_PROTOCOL'):
        config.update({
            'security.protocol': os.environ.get('KAFKA_SECURITY_PROTOCOL', 'SASL_PLAINTEXT'),
            'sasl.mechanism': os.environ.get('KAFKA_SASL_MECHANISM', 'SCRAM-SHA-512'),
            'sasl.username': os.environ.get('KAFKA_SASL_USERNAME', ''),
            'sasl.password': os.environ.get('KAFKA_SASL_PASSWORD', ''),
        })

    return Producer(config)


def delivery_callback(err, msg):
    """Callback for producer delivery reports."""
    if err:
        logger.error(f'Message delivery failed: {err}')
    else:
        logger.debug(f'Message delivered to {msg.topic()} [{msg.partition()}]')


def main():
    """Main filter processing loop."""
    input_topic = os.environ.get('INPUT_TOPIC', 'shop.products')
    output_topic = os.environ.get('OUTPUT_TOPIC', 'shop.products.filtered')

    logger.info(f"Starting Filter Service")
    logger.info(f"Input topic: {input_topic}")
    logger.info(f"Output topic: {output_topic}")
    logger.info(f"Forbidden keywords: {FORBIDDEN_KEYWORDS}")
    logger.info(f"Forbidden categories: {FORBIDDEN_CATEGORIES}")

    consumer = create_consumer()
    producer = create_producer()

    consumer.subscribe([input_topic])
    logger.info(f"Subscribed to {input_topic}")

    filtered_count = 0
    passed_count = 0

    try:
        while True:
            msg = consumer.poll(1.0)

            if msg is None:
                continue

            if msg.error():
                if msg.error().code() == KafkaError._PARTITION_EOF:
                    continue
                else:
                    logger.error(f"Consumer error: {msg.error()}")
                    continue

            try:
                # Parse the message
                value = json.loads(msg.value().decode('utf-8'))

                # Extract product from event
                product = value.get('product', value)

                # Check if product is forbidden
                if is_forbidden(product):
                    filtered_count += 1
                    logger.info(f"FILTERED: Product '{product.get('name')}' (total filtered: {filtered_count})")
                else:
                    # Forward allowed product to output topic
                    producer.produce(
                        output_topic,
                        key=msg.key(),
                        value=msg.value(),
                        callback=delivery_callback
                    )
                    producer.poll(0)
                    passed_count += 1
                    logger.info(f"PASSED: Product '{product.get('name')}' (total passed: {passed_count})")

            except json.JSONDecodeError as e:
                logger.error(f"Failed to parse message: {e}")
            except Exception as e:
                logger.error(f"Error processing message: {e}")

    except KeyboardInterrupt:
        logger.info("Shutting down...")
    finally:
        consumer.close()
        producer.flush()
        logger.info(f"Final stats - Filtered: {filtered_count}, Passed: {passed_count}")


if __name__ == "__main__":
    main()
