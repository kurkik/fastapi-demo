"""Across protocols, both ways - and one name in two Redis places, which never meet."""
from app.broker import kafka, redis
from app.common.models import Invoice, Order


# Redis into Kafka: orders queued on a list are invoiced on Kafka.
@redis.subscriber(list="orders")
@kafka.publisher("invoices")
async def invoice_queued(order: Order) -> Invoice:
    return Invoice(order_id=order.id, total=order.amount)


# `orders` the pub/sub channel is not `orders` the list: a broadcast here reaches no list worker.
@redis.subscriber("orders")
async def watch_orders(order: Order) -> None: ...
