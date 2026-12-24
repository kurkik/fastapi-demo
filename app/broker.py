"""Where the brokers are created. Everything else imports them."""
from faststream.kafka import KafkaBroker
from faststream.mqtt import MQTTBroker
from faststream.nats import NatsBroker
from faststream.rabbit import RabbitBroker
from faststream.redis import RedisBroker

from app.settings import settings

kafka = KafkaBroker(settings.kafka_url, description="Orders cluster")
rabbit = RabbitBroker(settings.rabbit_url, description="Order events")
mqtt = MQTTBroker(settings.mqtt_url, version="5.0", description="Device telemetry")
nats = NatsBroker(settings.nats_url, description="Shipping pipeline")
redis = RedisBroker(settings.redis_url, description="Carts and sessions")
reporting = KafkaBroker(settings.kafka_url, description="Reporting")
