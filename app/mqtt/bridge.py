"""Across protocols, both ways: MQTT readings forwarded to Kafka, Kafka commands forwarded to MQTT."""
from faststream.mqtt import QoS

from app.broker import kafka, mqtt
from app.mqtt.models import Command, Reading


@mqtt.subscriber("sensors/+/readings", qos=QoS.AT_LEAST_ONCE)
@kafka.publisher("readings")
async def forward_reading(reading: Reading) -> Reading:
    return reading


@kafka.subscriber("device-commands", group_id="devices")
async def dispatch(command: Command) -> None:
    await mqtt.publish(command, "devices/commands", qos=QoS.AT_LEAST_ONCE)
