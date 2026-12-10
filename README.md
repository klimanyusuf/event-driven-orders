# event-driven-orders

An order flow built on events, with the failure modes handled explicitly. It covers the transactional outbox, at-least-once delivery, idempotent consumers and a saga with compensation.

## Why it exists

The common bug in event-driven systems is a dual write: the service updates its database, then publishes an event, and a crash between the two loses the event or leaves them out of step. Retries then double-apply effects. This project shows the patterns that prevent each of those.

## Flow

```
place_order ──(one transaction)──> orders + outbox
relay ──────────────────────────> broker (may deliver twice)
inventory: OrderPlaced -> InventoryReserved | InventoryRejected
payment:   InventoryReserved -> PaymentSucceeded | PaymentFailed
orders:    PaymentSucceeded -> CONFIRMED
           PaymentFailed -> CANCELLED + InventoryReleaseRequested
inventory: InventoryReleaseRequested -> stock restored
```

## Patterns

- **Transactional outbox.** The order row and its event are written in one transaction. The relay publishes outbox rows afterward.
- **Idempotent consumers.** Each consumer group records processed event IDs in the same transaction as its effects. A duplicate becomes a no-op.
- **Commit after effects.** The broker offset moves only after the transaction commits. A crash causes redelivery, not loss.
- **Saga compensation.** A declined payment triggers a stock release. The saga is choreographed, and each step is a local transaction.

## Run

```bash
pip install -r requirements.txt
pytest -q
```

Tests cover the happy path, insufficient stock, payment decline with compensation, a relay crash that causes duplicate delivery, a consumer crash that must roll back, and atomicity of order creation.

## Limits

- **In-process broker.** It stands in for Kafka or SNS/SQS. Real brokers need the same consumer discipline, plus partitioning by key to keep per-order order.
- **No dead-letter queue.** A poison event blocks its topic forever. Production needs a retry budget that routes to a DLQ.
- **No HTTP API.** The system is driven from Python for clarity.
- **Choreography only.** Complex sagas with many steps are easier to reason about as an orchestrator.
