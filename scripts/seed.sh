#!/usr/bin/env bash
# Sends one message into every entry channel and waits for what the application forwards, so every row of
# expected/forwards.md is seen at runtime. Exits 1 when one does not arrive.
#
#   docker compose up -d --wait && ./scripts/seed.sh
#
# The script is shell on purpose: a Python file here would be read as part of the application.
set -euo pipefail
cd "$(dirname "$0")/.."

docker compose exec -T app python - <<'PY'
import asyncio, uuid

from faststream.kafka import KafkaBroker
from faststream.mqtt import MQTTBroker
from faststream.nats import NatsBroker
from faststream.rabbit import ExchangeType, RabbitBroker, RabbitExchange, RabbitQueue
from faststream.redis import RedisBroker, StreamSub

from app.settings import settings as s

kafka, rabbit = KafkaBroker(s.kafka_url, logger=None), RabbitBroker(s.rabbit_url, logger=None)
nats, redis = NatsBroker(s.nats_url, logger=None), RedisBroker(s.redis_url, logger=None)
mqtt = MQTTBroker(s.mqtt_url, version="5.0", logger=None)
seen = set()


def watch(name, subscriber):
    async def handler(body):  # no annotation: any payload is accepted
        seen.add(name)

    subscriber(handler)


for topic in ["invoices", "audit", "notifications", "tenant-acme.archive", "shop.refunds", "readings", "deliveries"]:
    watch(f"kafka {topic}", kafka.subscriber(topic, group_id=f"seed-{uuid.uuid4()}", auto_offset_reset="earliest"))

orders = RabbitExchange("orders", type=ExchangeType.TOPIC, durable=True)
broadcast = RabbitExchange("broadcast", type=ExchangeType.FANOUT)
for queue in ["receipts", "notifications-out", "warehouse.restocked"]:
    watch(f"rabbit {queue}", rabbit.subscriber(queue))
for key in ["order.shipped", "order.delivered", "order.created"]:
    watch(f"rabbit orders/{key}", rabbit.subscriber(RabbitQueue(f"seed-{key}", routing_key=key, auto_delete=True), orders))
watch("rabbit broadcast", rabbit.subscriber(RabbitQueue("seed-broadcast", auto_delete=True), broadcast))

for topic in ["alerts/temperature", "pager/oncall", "devices/maintenance", "devices/status", "escalations",
              "factory/line/summary", "devices/commands"]:
    watch(f"mqtt {topic}", mqtt.subscriber(topic))

for subject in ["shipments.created", "shipments.tracking", "shipments.escalated", "shipments.rerouted",
                "support.tickets", "warehouse.levels", "shipments.delayed"]:
    watch(f"nats {subject}", nats.subscriber(subject))

watch("redis channel carts.updated", redis.subscriber("carts.updated"))
watch("redis channel search.reindex", redis.subscriber("search.reindex"))
watch("redis list abandoned-carts", redis.subscriber(list="abandoned-carts"))
watch("redis list inventory:levels", redis.subscriber(list="inventory:levels"))
watch("redis stream audit-trail", redis.subscriber(stream=StreamSub("audit-trail", last_id="0")))
watch("redis stream audit-archive", redis.subscriber(stream=StreamSub("audit-archive", last_id="0")))

order = {"id": 1, "customer": "ada", "amount": 12.5}
reading = {"device_id": "d1", "value": 91.0}
alert = {"device_id": "d1", "level": "high"}
shipment = {"order_id": 1, "carrier": "dhl"}
cart = {"cart_id": "c1", "sku": "book", "quantity": 1}


async def main():
    brokers = [kafka, rabbit, mqtt, nats, redis]
    for broker in brokers:
        await broker.start()
    await asyncio.sleep(5)

    for topic in ["orders", "orders-eu", "orders-accepted", "shop.returns", "orders-confirmed"]:
        await kafka.publish(order, topic)
    await kafka.publish({"event": "signup"}, "tenant-acme.events")
    await kafka.publish({"device_id": "d1", "action": "restart"}, "device-commands")
    await kafka.publish(shipment, "carrier-updates")
    await kafka.publish(cart, "checkouts")

    await rabbit.publish(order, "payments")
    await rabbit.publish(order, exchange=orders, routing_key="order.created")
    await rabbit.publish({"recipient": "ada", "text": "hi"}, "notifications-in")
    await rabbit.publish(order, "warehouse.restock")

    await mqtt.publish(reading, "sensors/d1/temperature")
    await mqtt.publish({"uptime_seconds": 60}, "devices/d1/heartbeat")
    await mqtt.publish(alert, "alerts/overheat")
    await mqtt.publish(reading, "factory/line/1/events")
    await mqtt.publish(reading, "sensors/d1/readings")

    await nats.publish(order, "orders.eu.created")
    await nats.publish(shipment, "shipments.delayed")
    await nats.publish(shipment, "shipments.lost.eu")
    await nats.publish({"sku": "book", "quantity": 3}, "warehouse.stock.book")
    await nats.publish({"order_id": 1, "status": "delivered"}, "shipments.delivered")

    await redis.publish(cart, "carts.updated")
    await redis.publish({"path": "/", "user": "ada"}, stream="page-views")
    await redis.publish(cart, "carts.c1.abandoned")
    await redis.publish("k1", "cache.invalidate")
    await redis.publish({"sku": "book", "quantity": 3}, stream="inventory:restocks")
    await redis.publish(order, list="orders")

    await asyncio.sleep(10)
    for broker in brokers:
        await broker.stop()


expected = """kafka invoices|kafka audit|kafka notifications|kafka tenant-acme.archive|kafka shop.refunds|kafka readings|
kafka deliveries|rabbit receipts|rabbit notifications-out|rabbit warehouse.restocked|rabbit orders/order.shipped|
rabbit orders/order.delivered|rabbit orders/order.created|rabbit broadcast|mqtt alerts/temperature|mqtt pager/oncall|
mqtt devices/maintenance|mqtt devices/status|mqtt escalations|mqtt factory/line/summary|mqtt devices/commands|
nats shipments.created|nats shipments.tracking|nats shipments.escalated|nats shipments.rerouted|nats support.tickets|
nats warehouse.levels|nats shipments.delayed|redis channel carts.updated|redis channel search.reindex|
redis list abandoned-carts|redis list inventory:levels|redis stream audit-trail|redis stream audit-archive"""
asyncio.run(main())
missing = 0
for name in (n.strip() for n in expected.split("|")):
    ok = name in seen
    missing += not ok
    print(("ok      " if ok else "MISSING ") + name)
raise SystemExit(1 if missing else 0)
PY
