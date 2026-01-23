from typing import Optional
from pydantic_settings import BaseSettings


class Settings(BaseSettings):
    kafka_bootstrap_servers: str = "localhost:9092,localhost:9093,localhost:9094"
    schema_registry_url: str = "http://localhost:8081"
    app_port: int = 8002

    topic_customers: str = "client.customers"
    topic_orders: str = "client.orders"

    # Security settings
    kafka_security_protocol: str = "PLAINTEXT"
    kafka_sasl_mechanism: Optional[str] = None
    kafka_sasl_username: Optional[str] = None
    kafka_sasl_password: Optional[str] = None
    kafka_ssl_truststore_location: Optional[str] = None
    kafka_ssl_truststore_password: Optional[str] = None
    kafka_ssl_keystore_location: Optional[str] = None
    kafka_ssl_keystore_password: Optional[str] = None

    class Config:
        env_file = ".env"
        extra = "ignore"


settings = Settings()
