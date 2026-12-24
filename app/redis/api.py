"""FastAPI integration: the FastAPI RedisRouter is a broker of its own - here on database 1."""
from fastapi import FastAPI
from faststream.redis.fastapi import RedisRouter

from app.redis.models import CartEvent

api_router = RedisRouter("redis://localhost:6379", db=1)


@api_router.subscriber("api.carts")
async def api_carts(event: CartEvent) -> None: ...


api = FastAPI()
api.include_router(api_router)
