"""JetStream objects, declared once and used through variables."""
from faststream.nats import JStream, PullSub

# Every shipment subject is stored, so a consumer that was down catches up.
SHIPMENTS = JStream("shipments", subjects=["shipments.>"])

# The ledger fetches in batches of 20 and handles each batch at once.
LEDGER_BATCH = PullSub(batch_size=20, batch=True)
