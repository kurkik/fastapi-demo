from pydantic_settings import BaseSettings


class Settings(BaseSettings):
    """Broker addresses and channel names that come from the environment."""

    kafka_url: str = "localhost:9092"
    audit_topic: str = "audit"
    rabbit_url: str = "amqp://guest:guest@localhost:5672/"
    mqtt_url: str = "mqtt://localhost:1883"
    nats_url: str = "nats://localhost:4222"
    redis_url: str = "redis://localhost:6379/0"


settings = Settings()
