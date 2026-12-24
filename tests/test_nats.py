"""Test brokers and subscribers are not the application's messaging, so no analysis should report them."""
from faststream.nats import NatsBroker, TestNatsBroker

from app.broker import nats
from app.nats.handlers import dispatch_order

test_nats = NatsBroker()


@test_nats.subscriber("test-only.subject")
async def only_in_tests(body: str) -> None: ...


async def test_dispatch_order():
    async with TestNatsBroker(nats) as br:
        await br.publish({"id": 1, "customer": "c", "amount": 1.0}, "orders.eu.created")
        dispatch_order.mock.assert_called_once()
