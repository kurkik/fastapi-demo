# Forwards a correct analysis reports

Written from the source. `./scripts/seed.sh` shows them at runtime.

## Across protocols (7)

| From | To |
|---|---|
| MQTT `sensors/+/readings` | Kafka `readings` |
| Kafka `device-commands` | MQTT `devices/commands` |
| NATS `shipments.delivered` | Kafka `deliveries` |
| Kafka `carrier-updates` | NATS `shipments.delayed` |
| Kafka `orders-confirmed` | RabbitMQ `orders/order.created` |
| Kafka `checkouts` | Redis `carts.updated` |
| Redis list `orders` | Kafka `invoices` |

## Within a protocol

| From | Kind | To |
|---|---|---|
| Kafka `orders` | reply | Kafka `invoices` |
| Kafka `orders-eu`, `orders-us` | reply | Kafka `notifications` |
| Kafka `orders-accepted` | call chain | Kafka `notifications` |
| Kafka `invoices` | direct | Kafka `audit` |
| Kafka `tenant-{tenant}.events` | direct | Kafka `tenant-{tenant}.archive` |
| Kafka `shop.returns` | reply | Kafka `shop.refunds` |
| RabbitMQ `payments` | reply | RabbitMQ `receipts` |
| RabbitMQ `orders/order.created` | reply | RabbitMQ `orders/order.shipped` |
| RabbitMQ `orders/order.shipped` | call chain | RabbitMQ `orders/order.delivered` |
| RabbitMQ `notifications-in` | direct | RabbitMQ `notifications-out`, `broadcast` |
| RabbitMQ `warehouse.restock` | reply | RabbitMQ `warehouse.restocked` |
| MQTT `sensors/+/temperature` | reply | MQTT `alerts/temperature` |
| MQTT `devices/{device_id}/heartbeat` | reply | MQTT `devices/status` |
| MQTT `alerts/temperature` | direct | MQTT `pager/oncall`, `devices/maintenance` |
| MQTT `alerts/overheat` | call chain | MQTT `escalations` |
| MQTT `factory/line/+/events` | reply | MQTT `factory/line/summary` |
| NATS `orders.*.created` | reply | NATS `shipments.created` |
| NATS `shipments.created` | reply | NATS `shipments.tracking` |
| NATS `shipments.delayed` | direct | NATS `shipments.escalated`, `shipments.rerouted` |
| NATS `shipments.lost.>` | call chain | NATS `support.tickets` |
| NATS `warehouse.stock.*` | reply | NATS `warehouse.levels` |
| Redis `carts.updated` | reply | Redis list `reminders` |
| Redis stream `page-views` | reply | Redis stream `audit-trail` |
| Redis `carts.{cart_id}.abandoned` | call chain | Redis list `abandoned-carts` |
| Redis `cache.*` | direct | Redis `search.reindex`, stream `audit-archive` |
| Redis stream `inventory:restocks` | reply | Redis list `inventory:levels` |
