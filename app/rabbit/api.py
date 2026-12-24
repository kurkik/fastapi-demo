"""FastAPI integration: the FastAPI RabbitRouter is a broker of its own."""
from fastapi import FastAPI
from faststream.rabbit.fastapi import RabbitRouter

from app.common.models import Order

api_router = RabbitRouter("amqp://guest:guest@localhost:5672/")


@api_router.subscriber("api-payments")
async def api_payment(order: Order) -> None: ...


api = FastAPI()
api.include_router(api_router)
