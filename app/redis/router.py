"""A router: its prefix belongs to every channel, list and stream it subscribes and publishes to."""
from faststream.redis import RedisRouter

from app.redis.models import StockLevel

router = RedisRouter(prefix="inventory:")


@router.subscriber(stream="restocks")
@router.publisher(list="levels")
async def restock(level: StockLevel) -> StockLevel:
    return level
