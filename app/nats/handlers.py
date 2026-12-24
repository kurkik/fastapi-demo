"""Shipping on NATS, core subjects and JetStream."""
from faststream.nats import DeliverPolicy

from app.broker import nats
from app.common.models import Order
from app.nats.models import Delivery, Shipment
from app.nats.service import open_ticket
from app.nats.streams import LEDGER_BATCH, SHIPMENTS

# Publisher object on JetStream: the stream stores what it sends. A reply where it decorates.
tracking = nats.publisher("shipments.tracking", stream=SHIPMENTS, description="Tracking updates")


# Core NATS: a `*` wildcard and a queue group, so each order goes to one dispatcher. Stacked publisher = reply.
@nats.subscriber("orders.*.created", "dispatchers")
@nats.publisher("shipments.created")
async def dispatch_order(order: Order) -> Shipment:
    """Picks a carrier for a new order."""
    return Shipment(order_id=order.id, carrier="dhl")


# JetStream push consumer: durable, starting from new messages; replies through the publisher object.
@nats.subscriber("shipments.created", stream=SHIPMENTS, durable="tracker", deliver_policy=DeliverPolicy.NEW)
@tracking
async def track(shipment: Shipment) -> Delivery:
    return Delivery(order_id=shipment.order_id, status="in-transit")


# JetStream pull consumer: batches of 20, handled as one list.
@nats.subscriber("shipments.tracking", stream=SHIPMENTS, pull_sub=LEDGER_BATCH, durable="ledger")
async def ledger(deliveries: list[Delivery]) -> None: ...


# Direct forwards: a publish on the broker into the stream, and the publisher object sent to another subject.
@nats.subscriber("shipments.delayed")
async def on_delay(shipment: Shipment) -> None:
    await nats.publish(shipment, "shipments.escalated", stream="shipments")
    await tracking.publish(shipment, subject="shipments.rerouted")


# A call chain through a service function, from every lost-shipment subject (`>`).
@nats.subscriber("shipments.lost.>")
async def on_lost(shipment: Shipment) -> None:
    await open_ticket(shipment)
