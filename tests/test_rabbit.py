"""Test brokers and subscribers are not the application's messaging, so no analysis should report them."""
from faststream.rabbit import RabbitBroker, TestRabbitBroker

from app.broker import rabbit
from app.rabbit.handlers import take_payment

test_rabbit = RabbitBroker()


@test_rabbit.subscriber("test-only-queue")
async def only_in_tests(body: str) -> None: ...


async def test_take_payment():
    async with TestRabbitBroker(rabbit) as br:
        await br.publish({"id": 1, "customer": "a", "amount": 2.5}, queue="payments")
        take_payment.mock.assert_called_once()
