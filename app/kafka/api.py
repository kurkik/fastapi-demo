"""FastAPI integration: an HTTP endpoint that publishes, and a subscriber on the FastAPI router."""
from fastapi import FastAPI
from faststream.kafka.fastapi import KafkaRouter

from app.common.models import Order

api_router = KafkaRouter("localhost:9092")


@api_router.subscriber("api-orders")
async def api_order(order: Order) -> None: ...


@api_router.post("/orders")
async def create_order(order: Order) -> None:
    await api_router.broker.publish(order, "api-orders")


api = FastAPI()
api.include_router(api_router)
