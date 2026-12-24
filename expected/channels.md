# Channels a correct analysis reports

Written from the source. Cross-protocol and other forwards are in [forwards.md](forwards.md).

## Kafka

- Broker `kafka` (`app/broker.py:10`); router `router`, prefix `shop.`.
- Receives: `orders` (group `billing`, `Order`, replies to `invoices`), `orders` again (group `analytics`), `orders-eu`/`orders-us` (replies to
  `notifications`), `orders-accepted`, `invoices`, pattern `tenant-{tenant}.events`, `shop.returns` (replies to
  `shop.refunds`), `api-orders`.
- Sends: `audit` (settings field, direct forward from `audit_invoice`), `notifications` (call chain from
  `on_accepted`), `tenant-{tenant}.archive` (expression).
- Nothing from `tests/`.

## RabbitMQ

A RabbitMQ channel is the exchange and the routing key: just the key on the default exchange, `exchange/key` on a
direct or topic exchange, the exchange alone for fanout. Queues are recorded on the channel's binding.

- Broker `rabbit` (`app/broker.py:11`), `amqp`, server `localhost:5672`; router
  `router`, prefix `warehouse.`; FastAPI `api_router` is a broker, included in the app `api`.
- Receives: `payments` (`Order`, replies to `receipts`), `orders/order.created` (queue `orders-created`, replies to
  `orders/order.shipped`), `broadcast` (fanout, quorum queue `audit`), `orders/order.shipped` (queue
  `orders-shipped`), `notifications-in`, `warehouse.restock` (replies to `warehouse.restocked`), `api-payments`.
- Sends: `notifications-out` and `broadcast` (direct forwards from `relay`), `orders/order.delivered` (call chain
  from `on_shipped`), `orders/order.created` (forward from the Kafka subscriber `confirm` on `orders-confirmed`).
- Nothing from `tests/`.

`uv run faststream docs gen app.main:rabbit_app` writes FastStream's own document for this side.

## MQTT

An MQTT channel is the topic as written: a subscriber's filter keeps its `+`, `#` and `{name}` levels, and is not
matched against published topics. `qos` and `retain` go on the operations; a shared subscription's group is the
subscriber's group, not part of the topic.

- Broker `mqtt` (`app/broker.py:12`), server `localhost:1883` (the default of `Settings.mqtt_url`), protocol
  version `5.0`; router `router`, prefix `factory/`; FastAPI `api_router` is a broker, included in the app `api`, `localhost:1883`, MQTT `3.1.1`.
- Receives: `sensors/+/temperature` (qos 1, `Reading`, replies to `alerts/temperature`), `telemetry/#` (qos 2,
  shared group `ingest`), `devices/{device_id}/heartbeat` (replies to `devices/status`, retained), `alerts/temperature`,
  `alerts/overheat`, `sensors/+/readings`, `factory/line/+/events` (replies to `factory/line/summary`),
  `api/telemetry`.
- Sends: `pager/oncall` and `devices/maintenance` (direct forwards from `page`; the second overrides the publisher
  object's topic), `escalations` (call chain from `on_overheat`), `devices/commands` (forward from the Kafka
  subscriber `dispatch` on `device-commands`), Kafka `readings` (forward from the MQTT subscriber `forward_reading`).
- Nothing from `tests/`.

`uv run faststream docs gen app.main:mqtt_app` writes FastStream's own document for this side.

## NATS

A NATS channel is the subject as written: a subscriber's keeps its `*`, `>` and `{name}` tokens, and is not matched
against published subjects. A queue group is the subscriber's group, written as the NATS binding's `queue`. JetStream
facts - the stream, the durable consumer, its deliver policy and pull batches - go on the operations as
`x-nats-stream` and `x-nats-consumer`. A key-value watcher's channel is `$KV.<bucket>.<keys>`, an object store
watcher's `$O.<bucket>.M.>`: where NATS delivers their changes.

- Broker `nats` (`app/broker.py:13`), server `localhost:4222` (the default of `Settings.nats_url`), no protocol
  version (FastStream's `"custom"` is not one); router `router`, prefix `warehouse.`; FastAPI `api_router`, included in the app `api`, is a
  broker with two servers, `localhost:4222` and `localhost:4223`.
- Receives: `orders.*.created` (queue `dispatchers`, `Order`, replies to `shipments.created`), `shipments.created`
  (stream `shipments`, durable `tracker`, deliver policy `new`, replies to `shipments.tracking`),
  `shipments.tracking` (pull consumer `ledger`, batches of 20), `shipments.delayed`, `shipments.lost.>`,
  `$KV.settings.carriers.>`, `$KV.limits.rates`, `$O.labels.M.>`, `warehouse.stock.*` (queue `stockers`, replies to
  `warehouse.levels`), `shipments.delivered`, `api.shipments`.
- Sends: `shipments.escalated` (into stream `shipments`) and `shipments.rerouted` (the publisher object's subject
  overridden), both direct forwards from `on_delay`; `support.tickets` (call chain from `on_lost`);
  `shipments.delayed` (forward from the Kafka subscriber `relay_delay` on `carrier-updates`); Kafka `deliveries`
  (forward from the NATS subscriber `forward_delivery`).
- Nothing from `tests/`.

`uv run faststream docs gen app.main:nats_app` writes FastStream's own document for this side.

## Redis

A Redis channel is a pub/sub channel, a list or a stream, and the three never meet: `orders` the channel and `orders`
the list are two channels in the document (keys `orders` and `orders-list`), each with `x-redis.type`. The AsyncAPI
Redis binding has no fields, so everything the source states goes into `x-redis` extensions: on the operation the
command (`subscribe`, `psubscribe`, `lpop`, `xreadgroup`, `publish`, `rpush`, `xadd`), a stream's group and
consumer, batches, `maxRecords` and `maxlen`. Patterns (`cache.*`, `carts.{cart_id}.abandoned`) stay as written and
are not matched against published channels.

- Broker `redis` (`app/broker.py:14`), server `localhost:6379`, database 0 (the default of `Settings.redis_url`);
  router `router`, prefix `inventory:`; FastAPI `api_router`, included in the app `api`, is a broker on `localhost:6379`, database 1.
- Receives: `carts.updated` (`CartEvent`, replies to the list `reminders`), the list `reminders` (a batch of up to
  50), the stream `page-views` (group `analytics`, consumer `analytics-1`, replies to the stream `audit-trail` with
  `maxlen` 10000), `carts.{cart_id}.abandoned` and `cache.*` (patterns), the list `orders` (replies to Kafka
  `invoices`), the channel `orders`, the stream `inventory:restocks` (replies to the list `inventory:levels`),
  `api.carts`.
- Sends: `search.reindex` and the stream `audit-archive` (the publisher object's stream overridden, `maxlen` 10000),
  both direct forwards from `on_cache_event`; the list `abandoned-carts` (call chain from `on_abandoned`);
  `carts.updated` (forward from the Kafka subscriber `relay_checkout` on `checkouts`).
- Nothing from `tests/`.

`uv run faststream docs gen app.main:redis_app` writes FastStream's own document for this side.
