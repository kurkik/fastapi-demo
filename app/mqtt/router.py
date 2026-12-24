"""A router: its prefix belongs to every topic it subscribes and publishes to."""
from faststream.mqtt import MQTTRouter

from app.mqtt.models import Reading

router = MQTTRouter(prefix="factory/")


@router.subscriber("line/+/events")
@router.publisher("line/summary")
async def summarise(reading: Reading) -> Reading:
    return reading
