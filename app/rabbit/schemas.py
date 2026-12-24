"""Queues and exchanges, declared once and imported by name."""
from faststream.rabbit import ExchangeType, QueueType, RabbitExchange, RabbitQueue

# A topic exchange: a channel on it is the exchange plus a routing key, `orders/order.created`.
orders_exchange = RabbitExchange("orders", type=ExchangeType.TOPIC, durable=True)

# A fanout exchange routes by nothing: the exchange alone is the channel.
broadcast = RabbitExchange("broadcast", type=ExchangeType.FANOUT)

created_queue = RabbitQueue("orders-created", routing_key="order.created", durable=True)
audit_queue = RabbitQueue("audit", queue_type=QueueType.QUORUM)
