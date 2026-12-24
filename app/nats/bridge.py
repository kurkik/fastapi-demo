"""Across protocols, both ways: deliveries forwarded to Kafka, Kafka carrier updates forwarded to NATS."""
from app.broker import kafka, nats
from app.nats.models import Delivery, Shipment


@nats.subscriber("shipments.delivered")
@kafka.publisher("deliveries")
async def forward_delivery(delivery: Delivery) -> Delivery:
    return delivery


@kafka.subscriber("carrier-updates", group_id="warehouse")
async def relay_delay(shipment: Shipment) -> None:
    await nats.publish(shipment, "shipments.delayed")
