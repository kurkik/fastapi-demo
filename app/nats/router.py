"""A router: its prefix belongs to every subject it subscribes and publishes to."""
from faststream.nats import NatsRouter

from app.nats.models import StockLevel

router = NatsRouter(prefix="warehouse.")


@router.subscriber("stock.*", "stockers")
@router.publisher("stock.levels")
async def count_stock(level: StockLevel) -> StockLevel:
    return level
