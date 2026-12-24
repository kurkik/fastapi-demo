"""Test brokers and subscribers are not the application's messaging, so no analysis should report them."""
from faststream.kafka import KafkaBroker, TestKafkaBroker

from app.broker import kafka
from app.kafka.handlers import bill_order

test_broker = KafkaBroker()


@test_broker.subscriber("test-only-topic")
async def only_in_tests(body: str) -> None: ...


async def test_bill_order():
    async with TestKafkaBroker(kafka) as br:
        await br.publish({"id": 1, "customer": "a", "amount": 2.5}, topic="orders")
        bill_order.mock.assert_called_once()
