from app.broker import nats
from app.nats.models import Shipment


async def open_ticket(shipment: Shipment) -> None:
    await nats.publish(shipment, "support.tickets")
