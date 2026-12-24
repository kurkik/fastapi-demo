"""FastAPI integration: the FastAPI MQTTRouter is a broker of its own - here a host, a port and MQTT 3.1.1."""
from fastapi import FastAPI
from faststream.mqtt.fastapi import MQTTRouter

from app.mqtt.models import Reading

api_router = MQTTRouter("localhost", port=1883, version="3.1.1")


@api_router.subscriber("api/telemetry")
async def api_telemetry(reading: Reading) -> None: ...


api = FastAPI()
api.include_router(api_router)
