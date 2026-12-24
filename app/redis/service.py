from app.broker import redis
from app.redis.models import CartEvent


async def record_abandoned(event: CartEvent) -> None:
    await redis.publish(event, list="abandoned-carts")
