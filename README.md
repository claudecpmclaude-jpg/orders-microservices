# Order processing with microservices

Three small services (orders, inventory, payments) that place an order across
service boundaries without distributed transactions. The focus is on the parts
that usually go wrong in event-driven systems: lost or duplicated messages,
double charges, overselling and stuck queues.

**Stack:** TypeScript · Node 22 · Fastify · PostgreSQL · Redis Streams · Zod · Vitest · Docker

## How an order flows

```mermaid
sequenceDiagram
    participant C as Client
    participant O as Orders
    participant I as Inventory
    participant P as Payments
    C->>O: POST /orders (Idempotency-Key)
    O-->>C: 201 PENDING
    O->>I: OrderPlaced
    alt stock available
        I->>O: StockReserved
        O->>P: PaymentRequested
        alt charge ok
            P->>O: PaymentSucceeded → CONFIRMED
        else declined
            P->>O: PaymentFailed → CANCELLED
            O->>I: OrderCancelled (stock released)
        end
    else out of stock
        I->>O: StockRejected → CANCELLED
    end
```

The orders service orchestrates the saga. Each state change is guarded by the
current status (`UPDATE … WHERE status = 'PENDING'`), so a late or repeated event
can never move an order backwards.

## Reliability patterns

| Problem                                            | What this project does                                                                                                       | Where                               |
| -------------------------------------------------- | ---------------------------------------------------------------------------------------------------------------------------- | ----------------------------------- |
| Event lost if the process dies after the DB commit | **Transactional outbox**: the event is inserted in the same transaction as the state change; a relay publishes it afterwards | `src/shared/outbox.ts`              |
| Two relay instances sending the same row           | `SELECT … FOR UPDATE SKIP LOCKED`                                                                                            | `OutboxRelay.publishBatch`          |
| Same event delivered twice                         | **Idempotent consumer**: the event id is stored in `processed_messages` in the same transaction as the handler's writes      | `src/shared/inbox.ts`               |
| Client retries `POST /orders`                      | **Idempotency-Key** header; same key + same body replays the first response, same key + different body is `422`              | `src/services/orders/service.ts`    |
| Charging twice after a crash                       | The order id is the processor's idempotency key, plus a primary key on `payments.order_id`                                   | `src/services/payments/service.ts`  |
| Overselling the last unit                          | Rows locked in sku order (no deadlocks) and a `CHECK (available >= 0)` as the last line of defence                           | `src/services/inventory/service.ts` |
| A poison message blocking the queue                | Failed messages are retried after a delay; after 5 attempts, or if they can't be parsed, they move to a dead-letter stream   | `src/shared/consumer.ts`            |

Each service owns its own schema and only talks to the others through events.

## Running it

```bash
docker compose up --build
./scripts/demo.sh        # happy path, declined card, out of stock
```

Services: orders on `:3001`, inventory on `:3002`, payments on `:3003`.

```bash
curl -X PUT localhost:3001/products/mug -H 'content-type: application/json' -d '{"priceCents":2500}'
curl -X PUT localhost:3002/stock/mug    -H 'content-type: application/json' -d '{"available":3}'
curl -X POST localhost:3001/orders -H 'content-type: application/json' \
     -H 'Idempotency-Key: 7d0c…' -d '{"customerId":"ana","items":[{"sku":"mug","qty":2}]}'
curl localhost:3001/orders/<id>
```

The payment processor is a fake with fixed rules (customers whose id starts with
`blocked` are declined, and so is any amount over the limit), so every path can be
shown without a real card.

## Deploy

All three services come from the same image; the `SERVICE` variable picks which one a
container runs (`orders`, `inventory` or `payments`). They share one PostgreSQL database
and one Redis instance, and each service creates its own schema on start.

1. Provision PostgreSQL 16 and Redis 7.
2. Run three containers from the image with `DATABASE_URL`, `REDIS_URL`, `PORT` and
   `SERVICE` set (see `.env.example`). `docker-compose.yml` is a working example of the wiring.
3. Expose only the orders service publicly; inventory and payments only need to reach
   Redis and the database.

On a single server, `docker compose up -d --build` runs the whole system.

## Tests

The tests start all three services in-process against a real PostgreSQL and Redis.
Each test gets its own namespace (schemas and stream names), so runs don't interfere.

```bash
npm run lint                              # prettier
TEST_DATABASE_URL=postgresql://user:pass@localhost:5432/orders_test npm test
```

They cover: the full saga, out-of-stock and declined-payment compensation, 12
concurrent orders for the last unit across three inventory instances (exactly one
wins), concurrent requests with the same Idempotency-Key, duplicated events, an
outbox that is only drained after a "restart", and a malformed message going to
the dead-letter stream.

## What I would add for production

- Outbox relay via logical replication / CDC (e.g. Debezium) instead of polling.
- Metrics (lag per consumer group, dead-letter count) and tracing with the existing `correlationId`.
- A timeout for orders stuck in `STOCK_RESERVED`, and auth on the HTTP endpoints.

## License

MIT
