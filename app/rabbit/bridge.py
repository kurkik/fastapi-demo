"""Across protocols: a Kafka subscriber whose return value is published to RabbitMQ - a direct forward."""
from app.broker import kafka, rabbit
from app.common.models import Order
from app.rabbit.schemas import orders_exchange


@kafka.subscriber("orders-confirmed", group_id="shipping")
@rabbit.publisher(exchange=orders_exchange, routing_key="order.created")
async def confirm(order: Order) -> Order:
    return order
