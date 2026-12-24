"""Test brokers and subscribers are not the application's messaging, so no analysis should report them."""
from faststream.redis import RedisBroker, TestRedisBroker

from app.broker import redis
from app.redis.handlers import on_cart_updated

test_redis = RedisBroker()


@test_redis.subscriber("test-only.channel")
async def only_in_tests(body: str) -> None: ...


async def test_on_cart_updated():
    async with TestRedisBroker(redis) as br:
        await br.publish({"cart_id": "c1", "sku": "s1", "quantity": 1}, "carts.updated")
        on_cart_updated.mock.assert_called_once()
