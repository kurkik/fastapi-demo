from app.broker import kafka
from app.common.models import Notification, Order


async def accept_order(order: Order) -> None:
    await notify(order)


async def notify(order: Order) -> None:
    await kafka.publish(Notification(recipient=order.customer, text="accepted"), topic="notifications")
