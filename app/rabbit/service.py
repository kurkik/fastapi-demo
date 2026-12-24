from app.broker import rabbit
from app.common.models import Order
from app.rabbit.schemas import orders_exchange


async def ship(order: Order) -> None:
    await rabbit.publish(order, exchange=orders_exchange, routing_key="order.delivered")
