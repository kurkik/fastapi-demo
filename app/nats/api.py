"""FastAPI integration: the FastAPI NatsRouter is a broker of its own - here a list of two servers."""
from fastapi import FastAPI
from faststream.nats.fastapi import NatsRouter

from app.nats.models import Shipment

api_router = NatsRouter(["nats://localhost:4222", "nats://localhost:4223"])


@api_router.subscriber("api.shipments")
async def api_shipments(shipment: Shipment) -> None: ...


api = FastAPI()
api.include_router(api_router)
