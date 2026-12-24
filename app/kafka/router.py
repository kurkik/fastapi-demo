"""A router: its prefix belongs to every channel it declares."""
from faststream.kafka import KafkaRouter

from app.common.models import Order

router = KafkaRouter(prefix="shop.")


@router.subscriber("returns")
@router.publisher("refunds")
async def on_return(order: Order) -> Order:
    return order
