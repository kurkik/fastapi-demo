"""Key-value and object store watchers: NATS delivers their changes on `$KV.<bucket>.<key>` and `$O.<bucket>.M.>`."""
from faststream.nats import KvWatch, ObjWatch

from app.broker import nats


# Every key under `carriers.` in the `settings` bucket.
@nats.subscriber("carriers.>", kv_watch="settings")
async def on_carrier_setting(value: str) -> None: ...


# Rate limits, in a bucket someone else declares.
@nats.subscriber("rates", kv_watch=KvWatch("limits", declare=False))
async def on_rate_limit(value: str) -> None: ...


# Shipping labels uploaded to the `labels` object store.
@nats.subscriber("labels", obj_watch=ObjWatch(include_history=True))
async def on_label(name: str) -> None: ...
