"""Carts and sessions on Redis: channels, lists and streams."""
from faststream import Path

from app.broker import redis
from app.redis.channels import AUDIT, CACHE_EVENTS, PAGE_VIEWS, REMINDERS
from app.redis.models import CartEvent, PageView, Reminder
from app.redis.service import record_abandoned

# Publisher object on a capped stream. A reply where it decorates.
audit = redis.publisher(stream=AUDIT, description="Audit trail")


# Pub/sub, and a stacked publisher onto a list: the reply is queued for the reminder worker.
@redis.subscriber("carts.updated")
@redis.publisher(list="reminders")
async def on_cart_updated(event: CartEvent) -> Reminder:
    """Schedules a reminder for a cart that changed."""
    return Reminder(cart_id=event.cart_id, email="customer@example.com")


# A list, read in batches through a ListSub object.
@redis.subscriber(list=REMINDERS)
async def send_reminders(reminders: list[Reminder]) -> None: ...


# A stream read by a consumer group; replies through the publisher object.
@redis.subscriber(stream=PAGE_VIEWS)
@audit
async def count_view(view: PageView) -> PageView:
    return view


# A path parameter makes a pattern subscription; a call chain through a service function.
@redis.subscriber("carts.{cart_id}.abandoned")
async def on_abandoned(event: CartEvent, cart_id: str = Path()) -> None:
    await record_abandoned(event)


# Direct forwards: a publish on the broker, and the publisher object sent to another stream.
@redis.subscriber(channel=CACHE_EVENTS)
async def on_cache_event(key: str) -> None:
    await redis.publish(key, "search.reindex")
    await audit.publish(key, "audit-archive")
