"""Orders and billing on Kafka."""
from faststream import Logger, Path

from app.broker import kafka, reporting
from app.common.models import Invoice, Order
from app.kafka.constants import INVOICES_TOPIC, ORDERS_TOPIC
from app.kafka.service import accept_order
from app.settings import settings

# Publisher object: a reply where it decorates, a send where it publishes.
notifications = kafka.publisher("notifications", description="Customer notifications")


# Subscriber with a constant topic, a consumer group and a pydantic payload;
# stacked publisher on the same broker = reply (FastStream's @SendTo).
@kafka.subscriber(ORDERS_TOPIC, group_id="billing")
@kafka.publisher(INVOICES_TOPIC)
async def bill_order(order: Order, logger: Logger) -> Invoice:
    """Bills an incoming order and answers with its invoice."""
    logger.info("billing %s", order.id)
    return Invoice(order_id=order.id, total=order.amount)


# A second consumer of the same topic, in a group of its own: it sees every order, as billing does.
@kafka.subscriber(ORDERS_TOPIC, group_id="analytics")
async def record_order(order: Order, logger: Logger) -> None:
    logger.info("recording %s", order.id)


# Several topics on one subscriber; reply through the publisher object.
@kafka.subscriber("orders-eu", "orders-us")
@notifications
async def regional_order(order: Order) -> str:
    return f"order {order.id} received"


# Call chain: the handler publishes through a service function.
@kafka.subscriber("orders-accepted")
async def on_accepted(order: Order) -> None:
    await accept_order(order)


# Direct forward: publish inside the subscriber, to a settings-defined topic.
@kafka.subscriber(INVOICES_TOPIC)
async def audit_invoice(invoice: Invoice) -> None:
    await kafka.publish(invoice, settings.audit_topic)


# Pattern subscription and an f-string destination: both stay expressions.
@kafka.subscriber(pattern="tenant-{tenant}.events")
async def tenant_event(body: dict, tenant: str = Path()) -> None:
    await kafka.publish(body, f"tenant-{tenant}.archive")


# Invoices for the monthly reports, on a broker of their own.
@reporting.subscriber("reports")
async def keep_report(invoice: Invoice) -> None: ...
