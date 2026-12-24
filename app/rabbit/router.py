"""A router: its prefix belongs to every queue and routing key it declares."""
from faststream.rabbit import RabbitRouter

from app.common.models import Order

router = RabbitRouter(prefix="warehouse.")


@router.subscriber("restock")
@router.publisher("restocked")
async def restock(order: Order) -> Order:
    return order
