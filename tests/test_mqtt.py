"""Test brokers and subscribers are not the application's messaging, so no analysis should report them."""
from faststream.mqtt import MQTTBroker, TestMQTTBroker

from app.broker import mqtt
from app.mqtt.handlers import on_temperature

test_mqtt = MQTTBroker()


@test_mqtt.subscriber("test-only/topic")
async def only_in_tests(body: str) -> None: ...


async def test_on_temperature():
    async with TestMQTTBroker(mqtt) as br:
        await br.publish({"device_id": "d1", "value": 90.0}, "sensors/d1/temperature")
        on_temperature.mock.assert_called_once()
