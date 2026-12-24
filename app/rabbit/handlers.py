"""Order fulfilment on RabbitMQ."""
from faststream.rabbit import RabbitQueue

from app.broker import rabbit
from app.common.models import Invoice, Notification, Order
from app.rabbit.schemas import audit_queue, broadcast, created_queue, orders_exchange
from app.rabbit.service import ship

# Publisher object on the topic exchange: a reply where it decorates.
shipped = rabbit.publisher(exchange=orders_exchange, routing_key="order.shipped", description="Shipped orders")


# A plain queue on the default exchange; stacked publisher on the same broker = reply.
@rabbit.subscriber("payments")
@rabbit.publisher("receipts")
async def take_payment(order: Order) -> Invoice:
    """Charges an order and answers with its invoice."""
    return Invoice(order_id=order.id, total=order.amount)


# Queue and exchange objects through variables: channel `orders/order.created`, queue `orders-created`;
# replies through the publisher object.
@rabbit.subscriber(created_queue, orders_exchange)
@shipped
async def on_created(order: Order) -> Order:
    return order


# Fanout: every bound queue receives every message, so the channel is `broadcast`.
@rabbit.subscriber(audit_queue, broadcast)
async def audit(body: dict) -> None: ...


# Inline queue object, and a call chain through a service function.
@rabbit.subscriber(RabbitQueue("orders-shipped", routing_key="order.shipped"), orders_exchange)
async def on_shipped(order: Order) -> None:
    await ship(order)


# Direct forwards: publish inside the subscriber, to the default exchange and to the fanout exchange.
@rabbit.subscriber("notifications-in")
async def relay(note: Notification) -> None:
    await rabbit.publish(note, "notifications-out")
    await rabbit.publish(note, exchange=broadcast)
