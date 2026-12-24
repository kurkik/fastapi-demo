# Findings

What Kurkik Review (`kurkikr` 1.0.0-eap.1) reports on this shop: on `main`, then on each `test/*` branch compared with
`main` (`kurkikr diff --base main`).

## `main`

No findings. It reads 37 flows between channels, 7 of them from one broker to another, all listed in
[expected/forwards.md](expected/forwards.md).

Three channels are unresolved on Kafka: their names are built at run time, from a setting or an f-string, so they are
shown as written.

## `test/kafka-broker-not-started`

Reports get a Kafka broker of their own, with a subscriber on `reports`. Nothing gives it to an application or starts
it. The application runs, no test fails, and no message ever arrives.

- API: **1 added**, Kafka receive `reports`.
- Finding: 🟠 `kafka.broker.not-started` in `app/broker.py`: "Nothing starts this KafkaBroker: no application is given
  it, and nothing calls its start(). Its subscribers never receive a message, and nothing reports that."

## `test/remove-relay-checkout-listener`

The listener that turns a checkout into a cart update is deleted. Its producers still send to `checkouts`.

- API: **2 removed**, Kafka receive `checkouts` and Redis publish `carts.updated`.
- Redis `carts.updated` goes from "consumed, produced" to "consumed": somebody listens, nobody in this code sends.
- No findings. Removing a listener is not a mistake in the code that remains, which is why the diff matters.

## `test/add-shipments-returned-listener`

A listener for returned shipments, in the queue group `returns`, replying to `support.tickets`.

- API: **1 added**, NATS receive `shipments.returned`.
- `support.tickets` goes from "produced" to "produced, replied to".
- No findings.

## `test/nats-self-loop`

The stock service replies to `stock.levels` instead of `levels`, under the subject it listens to. The lost-shipment
subject `shipments.lost.>` becomes `shipments.>.lost`.

- API: **2 changed**: the reply moves from `warehouse.levels` to `warehouse.stock.levels`, and the subscribed subject
  changes.
- Finding: 🔴 `nats.subject.full-wildcard-not-last`: "'>' matches every remaining token, so it must be the last token of
  'shipments.>.lost'; NATS rejects the subscription otherwise."
- Finding: 🟠 `nats.listener.self-loop`: "count_stock() sends to 'warehouse.stock.levels' by its reply
  (@router.publisher), which it also listens to. It receives its own message and sends it again, so one message is
  processed without end unless a condition in the code stops it."

## `test/kafka-duplicate-group-id`

The analytics consumer of `orders` is given the group `billing`. The two consumers now split the orders between them:
some are never billed, others never recorded.

- API: **1 changed**, Kafka receive `orders`: group `analytics` → `billing`.
- **No finding.** This is a mistake Kurkik Review should report and does not yet.

## Current limitations

Planned for a later release:

- A duplicate Kafka group id is reported for Spring, not for FastStream.
- A broker or router that nothing starts is not reported when another variable or function has the same name.
- A NATS pull subscriber without `stream=` is reported for `pull_sub=True`, not for a `PullSub(...)` object.
