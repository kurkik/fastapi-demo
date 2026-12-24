from faststream.mqtt import QoS

from app.broker import mqtt
from app.mqtt.models import Alert


async def escalate(alert: Alert) -> None:
    await mqtt.publish(alert, "escalations", qos=QoS.EXACTLY_ONCE)
