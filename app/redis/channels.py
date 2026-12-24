"""Redis channel objects, used through variables."""
from faststream.redis import ListSub, PubSub, StreamSub

# Every cache event, whatever the key: a pattern subscription (PSUBSCRIBE cache.*).
CACHE_EVENTS = PubSub("cache.*", pattern=True)

# Reminders are popped from a list, up to 50 at a time, and handled as one batch.
REMINDERS = ListSub("reminders", batch=True, max_records=50)

# Page views are read by a consumer group, so each view is counted once across the analytics workers.
PAGE_VIEWS = StreamSub("page-views", group="analytics", consumer="analytics-1")

# The audit trail is a stream capped at 10 000 entries.
AUDIT = StreamSub("audit-trail", maxlen=10000)
