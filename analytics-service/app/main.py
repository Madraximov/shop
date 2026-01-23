"""
Analytics Service - Analyzes products and orders to generate recommendations.
Writes recommendations to analytics.recommendations topic.
"""
import os
import json
import logging
import uuid
from datetime import datetime
from collections import defaultdict
from confluent_kafka import Consumer, Producer, KafkaError

logging.basicConfig(level=logging.INFO)
logger = logging.getLogger(__name__)


class AnalyticsEngine:
    """Simple analytics engine for generating product recommendations."""

    def __init__(self):
        # Track products by category
        self.products_by_category = defaultdict(list)
        # Track order patterns
        self.category_order_count = defaultdict(int)
        # Track popular products
        self.product_order_count = defaultdict(int)

    def process_product(self, product: dict):
        """Process a product event and update analytics."""
        category = product.get("category", "uncategorized")
        product_id = product.get("id")
        name = product.get("name")
        price = product.get("price", 0)

        self.products_by_category[category].append({
            "id": product_id,
            "name": name,
            "price": float(price) if price else 0,
            "category": category
        })

        logger.debug(f"Processed product: {name} in category {category}")

    def process_order(self, order: dict):
        """Process an order event and update analytics."""
        items = order.get("items", [])

        for item in items:
            product_id = item.get("product_id")
            product_name = item.get("product_name", "")

            # Track product popularity
            self.product_order_count[product_id] += item.get("quantity", 1)

            # Infer category from product name (simplified)
            # In real scenario, we'd look up the product
            logger.debug(f"Processed order item: {product_name}")

    def generate_recommendations(self) -> list:
        """Generate recommendations based on collected analytics."""
        recommendations = []

        # Recommendation 1: Popular products (most ordered)
        if self.product_order_count:
            top_products = sorted(
                self.product_order_count.items(),
                key=lambda x: x[1],
                reverse=True
            )[:5]

            recommendations.append({
                "type": "popular_products",
                "title": "Популярные товары",
                "description": "Товары, которые чаще всего заказывают",
                "products": [
                    {"product_id": pid, "order_count": count}
                    for pid, count in top_products
                ]
            })

        # Recommendation 2: Category-based recommendations
        for category, products in self.products_by_category.items():
            if len(products) >= 3:
                # Recommend products in well-stocked categories
                sorted_products = sorted(products, key=lambda x: x["price"])

                recommendations.append({
                    "type": "category_spotlight",
                    "title": f"Товары в категории: {category}",
                    "description": f"Рекомендуемые товары из категории {category}",
                    "category": category,
                    "products": sorted_products[:5]
                })

        # Recommendation 3: Price-based recommendations
        all_products = []
        for products in self.products_by_category.values():
            all_products.extend(products)

        if all_products:
            # Budget-friendly options
            budget_products = sorted(all_products, key=lambda x: x["price"])[:5]
            recommendations.append({
                "type": "budget_friendly",
                "title": "Выгодные предложения",
                "description": "Товары по доступным ценам",
                "products": budget_products
            })

            # Premium options
            premium_products = sorted(all_products, key=lambda x: x["price"], reverse=True)[:5]
            recommendations.append({
                "type": "premium_selection",
                "title": "Премиум выбор",
                "description": "Лучшие товары премиум-класса",
                "products": premium_products
            })

        return recommendations


def create_consumer():
    """Create Kafka consumer with SASL authentication."""
    config = {
        'bootstrap.servers': os.environ.get('KAFKA_BOOTSTRAP_SERVERS', 'localhost:9092'),
        'group.id': 'analytics-group',
        'auto.offset.reset': 'earliest',
        'enable.auto.commit': True,
    }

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

    if os.environ.get('KAFKA_SECURITY_PROTOCOL'):
        config.update({
            'security.protocol': os.environ.get('KAFKA_SECURITY_PROTOCOL', 'SASL_PLAINTEXT'),
            'sasl.mechanism': os.environ.get('KAFKA_SASL_MECHANISM', 'SCRAM-SHA-512'),
            'sasl.username': os.environ.get('KAFKA_SASL_USERNAME', ''),
            'sasl.password': os.environ.get('KAFKA_SASL_PASSWORD', ''),
        })

    return Producer(config)


def delivery_callback(err, msg):
    if err:
        logger.error(f'Message delivery failed: {err}')
    else:
        logger.info(f'Recommendation delivered to {msg.topic()}')


def main():
    """Main analytics processing loop."""
    input_topics = os.environ.get('INPUT_TOPICS', 'shop.products.filtered,client.orders').split(',')
    output_topic = os.environ.get('OUTPUT_TOPIC', 'analytics.recommendations')

    logger.info(f"Starting Analytics Service")
    logger.info(f"Input topics: {input_topics}")
    logger.info(f"Output topic: {output_topic}")

    consumer = create_consumer()
    producer = create_producer()
    engine = AnalyticsEngine()

    consumer.subscribe(input_topics)
    logger.info(f"Subscribed to {input_topics}")

    message_count = 0
    recommendation_interval = 10  # Generate recommendations every N messages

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
                topic = msg.topic()
                value = json.loads(msg.value().decode('utf-8'))

                # Process based on topic
                if 'products' in topic:
                    product = value.get('product', value)
                    engine.process_product(product)
                    logger.info(f"Processed product from {topic}")
                elif 'orders' in topic:
                    order = value.get('order', value)
                    engine.process_order(order)
                    logger.info(f"Processed order from {topic}")

                message_count += 1

                # Generate recommendations periodically
                if message_count % recommendation_interval == 0:
                    recommendations = engine.generate_recommendations()

                    for rec in recommendations:
                        recommendation_event = {
                            "event_id": str(uuid.uuid4()),
                            "event_type": "RECOMMENDATION_GENERATED",
                            "recommendation": rec,
                            "timestamp": datetime.utcnow().isoformat(),
                            "messages_processed": message_count
                        }

                        producer.produce(
                            output_topic,
                            key=rec["type"].encode('utf-8'),
                            value=json.dumps(recommendation_event).encode('utf-8'),
                            callback=delivery_callback
                        )

                    producer.flush()
                    logger.info(f"Generated {len(recommendations)} recommendations after {message_count} messages")

            except json.JSONDecodeError as e:
                logger.error(f"Failed to parse message: {e}")
            except Exception as e:
                logger.error(f"Error processing message: {e}")

    except KeyboardInterrupt:
        logger.info("Shutting down...")
    finally:
        consumer.close()
        producer.flush()
        logger.info(f"Final message count: {message_count}")


if __name__ == "__main__":
    main()
