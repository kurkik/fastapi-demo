# An online shop on five brokers

A [FastStream](https://faststream.ag2.ai/latest/) application that shows what
[Kurkik Review](https://license.pavelon.dev/) reads from messaging code: which channels it receives from and sends to,
how a message travels from one broker to the next, what a pull request changes, and what it breaks.

## The shop

| Part of the shop | Broker | What happens |
|---|---|---|
| Orders and billing | Kafka | orders are billed, recorded for analytics and audited; returns are refunded |
| Fulfilment | RabbitMQ | a confirmed order is created, shipped and delivered; payments get receipts |
| Factory and devices | MQTT | sensors report temperatures, overheating pages the person on call |
| Shipping | NATS | carriers are picked, shipments tracked, lost ones become support tickets |
| Carts and sessions | Redis | checkouts update carts, abandoned carts are remembered |

The five parts are not separate. Messages cross from one broker to another:

```mermaid
flowchart LR
    K1([Kafka orders-confirmed]) --> R1([RabbitMQ orders/order.created]) --> R2([RabbitMQ orders/order.shipped]) --> R3([RabbitMQ orders/order.delivered])
    K2([Kafka device-commands]) --> M1([MQTT devices/commands])
    M2([MQTT sensors/+/readings]) --> K3([Kafka readings])
    K4([Kafka carrier-updates]) --> N1([NATS shipments.delayed]) --> N2([NATS shipments.escalated, shipments.rerouted])
    N3([NATS shipments.delivered]) --> K5([Kafka deliveries])
    K6([Kafka checkouts]) --> D1([Redis carts.updated]) --> D2([Redis list reminders])
    D3([Redis list orders]) --> K7([Kafka invoices]) --> K8([Kafka audit])
```

Nothing in a single file says this. It is what Kurkik Review puts together from the source.

## Five pull requests

`main` has no findings. Each `test/*` branch is one change somebody could send as a pull request.
[FINDINGS.md](FINDINGS.md) has the full report for each.

| Branch | The change | What Kurkik Review says |
|---|---|---|
| `test/kafka-broker-not-started` | a second Kafka cluster for reports, with a subscriber | one channel added; nothing starts the broker |
| `test/remove-relay-checkout-listener` | the `checkouts` listener is deleted | two operations removed: checkouts no longer reach the carts |
| `test/add-shipments-returned-listener` | returned shipments get a listener | one channel added, no findings |
| `test/nats-self-loop` | two subjects are renamed by mistake | a subscription NATS rejects, and a service that reads its own reply |
| `test/kafka-duplicate-group-id` | the analytics consumer joins the billing group | the group change, but no finding: a current limitation |

## Read it with Kurkik Review

Kurkik Review (`kurkikr`) reads the source; no broker has to run. It needs a license key:
[buy one or start the 14-day trial](https://buy.polar.sh/polar_cl_3Vb9TpnUbpRkl22SIQ18TrdDJP5ovgSgxy2RR0HNnWr).

```bash
kurkikr license set KURKIK-REVIEW-…
```

```bash
kurkikr
```

That writes the APIs, the topology and the findings to `.kurkik-review/`. To see what a branch changes:

```bash
git switch test/nats-self-loop
```

```bash
kurkikr diff --base main
```

In this repository on GitHub, `.github/workflows/kurkik-review.yml` posts the same report on every pull request.
It needs an offline key in the repository secret `KURKIK_REVIEW_LICENSE_LEASE`, and sends the findings to code scanning.

## Run the shop

Needs Docker with Compose v2 and these free ports: 9092, 5672, 15672, 1883, 4222, 6379.

```bash
docker compose up -d --wait --build
```

```bash
./scripts/seed.sh
```

The seed sends one message into every entry channel and prints `ok` for each destination it reaches. Stop with
`docker compose down`.

## What is in the code

Each part lives in `app/<protocol>/`: `handlers.py` with the subscribers, `service.py` with the call chains,
`router.py` with a prefixed router, `api.py` with a FastAPI app, and `bridge.py` where messages cross brokers.

| Protocol | Receives | Sends | Broker |
|---|---|---|---|
| Kafka | `orders`, `orders-eu`, `orders-us`, `orders-accepted`, `invoices`, `tenant-{tenant}.events`, `shop.returns`, `orders-confirmed`, `device-commands`, `carrier-updates`, `checkouts` | `invoices`, `notifications`, `audit`, `tenant-{tenant}.archive`, `shop.refunds`, `readings`, `deliveries` | `localhost:9092` |
| RabbitMQ | `payments`, `orders/order.created`, `orders/order.shipped`, `broadcast`, `notifications-in`, `warehouse.restock` | `receipts`, `orders/order.shipped`, `orders/order.delivered`, `orders/order.created`, `notifications-out`, `broadcast`, `warehouse.restocked` | `localhost:5672` |
| MQTT | `sensors/+/temperature`, `sensors/+/readings`, `telemetry/#`, `devices/{device_id}/heartbeat`, `alerts/temperature`, `alerts/overheat`, `factory/line/+/events` | `alerts/temperature`, `pager/oncall`, `devices/maintenance`, `devices/status`, `devices/commands`, `escalations`, `factory/line/summary` | `localhost:1883` |
| NATS | `orders.*.created`, `shipments.created`, `shipments.tracking`, `shipments.delayed`, `shipments.lost.>`, `shipments.delivered`, `warehouse.stock.*`, KV `settings` and `limits`, object store `labels` | `shipments.created`, `shipments.tracking`, `shipments.escalated`, `shipments.rerouted`, `support.tickets`, `shipments.delayed`, `warehouse.levels` | `localhost:4222` |
| Redis | channels `carts.updated`, `orders`, `cache.*`, `carts.{cart_id}.abandoned`; lists `reminders`, `orders`; streams `page-views`, `inventory:restocks` | channels `carts.updated`, `search.reindex`; lists `reminders`, `abandoned-carts`, `inventory:levels`; streams `audit-trail`, `audit-archive` | `localhost:6379` |

The FastAPI apps are not started by Compose. Run one with `uv run uvicorn app.kafka.api:api` after `uv add uvicorn`.

What a correct analysis reports, written from the source, is in [expected/](expected/):
[channels](expected/channels.md), [forwards](expected/forwards.md) and [findings](expected/inspections.md).

## License

[MIT](LICENSE) for this demo. Kurkik Review itself is proprietary and has its own license.
