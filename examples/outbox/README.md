# Transactional Outbox in Go (Postgres)

A runnable example of the **transactional outbox** pattern:

- an order service that writes an `orders` row and an `outbox` row in **one** Postgres transaction,
- a polling **relay** that claims unsent rows with `SELECT ... FOR UPDATE SKIP LOCKED`, publishes them, and marks them sent,
- an **idempotent consumer** that deduplicates by event ID with an `inbox` table,
- three scenarios, including a relay that **crashes between publish and mark-sent**, which produces a duplicate the consumer ignores.

The only dependency is [`pgx`](https://github.com/jackc/pgx). The broker is an in-memory channel behind a one-method `Publisher` interface, so the pattern stays visible instead of being buried in broker client code.

## Run it

Requires Go 1.25+ and Docker (or any Postgres 13+; set `DATABASE_URL` to point at it).

```bash
cd examples/outbox
docker compose up -d --wait

go run . dualwrite   # why "write the DB, then publish" is broken
go run . crash       # relay dies after publishing, before marking sent
go run . happy       # 4 concurrent writers, 2 competing relays

# integration tests (skipped without DATABASE_URL)
DATABASE_URL='postgres://postgres:postgres@localhost:5432/outbox?sslmode=disable' go test -race ./...
```

Each run creates the schema if needed and truncates the tables first.

## The problem: dual writes

A service that changes its database and also tells the world about it is writing to **two systems** that do not share a transaction:

```go
db.Exec("INSERT INTO orders ...")   // write #1: Postgres
broker.Publish("order.placed")      // write #2: Kafka / NATS / RabbitMQ ...
```

There is no ordering of those two lines that is safe:

| Order | Failure between the two | Result |
| --- | --- | --- |
| DB, then publish | crash, deploy, OOM, broker down, network blip | Order exists, **event lost forever**. Nothing records that it was owed. |
| Publish, then DB | crash, constraint violation, deadlock, DB down | **Ghost event** for an order that does not exist. A message cannot be unsent. |

`go run . dualwrite` shows both:

```
--- naive #1: commit order, then publish (broker is down) ---
error: order 1 committed but event lost: broker unavailable
orders=1 published=0  -> the order exists, nobody will ever hear about it

--- naive #2: publish, then insert order (insert fails a CHECK) ---
error: event already published but order not saved: ERROR: new row for relation "orders" violates check constraint ...
orders for bob=0 published=1  -> consumers were told about an order that does not exist
```

Note what the problem is **not**. It is not "the broker might lose messages" (that is broker durability, solved with replication and acks) and it is not "the broker might be down" (that is availability, solved with retries). It is **atomicity across two systems**: the state change and the announcement of it must both happen or neither.

### Why the obvious fixes fall short

- **Retry the publish.** Retries live in process memory. The failure case that matters is the process dying, and then the retry dies with it.
- **Compensation (catch the error, delete the order).** The compensating write is a third write to coordinate, and it can fail too. It also cannot run if the process is gone, and it cannot recall a ghost event that consumers already acted on.
- **Two-phase commit (XA).** Makes both writes atomic in theory, but most brokers (Kafka, NATS, SQS, Redis) do not support XA at all. Where it is available, a blocked coordinator holds locks in both systems, availability becomes the product of both systems' availability, and every request pays extra round trips.
- **Publish inside the DB transaction, before COMMIT.** The commit can still fail after the message is out, which is ghost event again.

## The fix: make it one write

The outbox turns two writes into one local transaction plus an asynchronous copy:

```mermaid
sequenceDiagram
    participant S as Order service
    participant DB as Postgres
    participant R as Relay
    participant B as Broker
    participant C as Consumer

    S->>DB: BEGIN
    S->>DB: INSERT INTO orders
    S->>DB: INSERT INTO outbox (event_id, payload)
    S->>DB: COMMIT  (atomic: both rows or neither)
    loop every interval
        R->>DB: SELECT ... WHERE sent_at IS NULL FOR UPDATE SKIP LOCKED
        R->>B: Publish(event_id, payload)
        R->>DB: UPDATE outbox SET sent_at = now(); COMMIT
    end
    B->>C: deliver (at least once)
    C->>C: INSERT INTO inbox(event_id) ON CONFLICT DO NOTHING + apply, one tx
```

1. **Write side** ([`orders.go`](orders.go)): the `outbox` table is in the same database as `orders`, so Postgres's ordinary ACID transaction covers both. If the transaction commits, the event is durably owed. If it rolls back, it was never owed. The request never touches the broker, so a broker outage cannot fail it.
2. **Relay** ([`relay.go`](relay.go)): reads unsent rows, publishes, marks them sent. Because the "owed" record is durable, the relay can crash, restart, or wait out a broker outage and simply pick up where it left off.
3. **Consumer** ([`consumer.go`](consumer.go)): records the event ID in `inbox` in the same transaction as its side effect.

## The trade-off: at-least-once

The relay still does two things, publish and `UPDATE ... sent_at`, against two systems. The difference is that the outbox makes the failure **recoverable in one direction only**: if the relay dies after publishing but before its transaction commits, Postgres rolls back, the rows are still unsent, and the next relay publishes them **again**.

So the outbox converts "maybe zero times" into "at least once". You trade lost events for duplicate events, and duplicates are fixable on the consumer side, whereas lost events are not fixable anywhere.

`go run . crash` shows exactly this:

```
msg="placed 3 orders; each wrote an order row and an outbox row in one transaction"
level=ERROR msg="relay crashed" relay=relay-1 published=3 marked_sent=0
msg="after crash" outbox_unsent=3
msg="relayed batch" relay=relay-1-restarted count=3
msg="duplicate ignored" component=consumer event_id=a3935f3d-...
msg="duplicate ignored" component=consumer event_id=be7698f8-...
msg="duplicate ignored" component=consumer event_id=af4b4bb1-...

RESULT: orders=3 published=6 applied=3 duplicates_ignored=3 customer_stats.order_count=3 outbox_unsent=0
The broker delivered 6 messages for 3 orders. Without the inbox, customer_stats would count 6 orders.
```

The crash is not faked with a flag check after commit. The relay drops its TCP connection to Postgres without committing (`conn.Hijack().Close()`), which is what the server sees when a process is killed. Postgres aborts the transaction and releases the row locks on its own.

### The idempotent consumer (inbox)

```go
tag, _ := tx.Exec(ctx, `INSERT INTO inbox (event_id) VALUES ($1) ON CONFLICT DO NOTHING`, m.ID)
if tag.RowsAffected() == 0 {
    return // seen it, skip
}
// apply the side effect in the SAME transaction, then COMMIT
```

The inbox insert and the side effect commit together. If the consumer crashes after applying but before acking, the redelivery finds the event ID and skips it. If two copies arrive at once on different workers, the second `INSERT` blocks on the primary key until the first commits, then inserts nothing. `customer_stats` is deliberately non-idempotent (`order_count + 1`) so a missing inbox would show up as a wrong number.

This only works when the side effect is in the same database as the inbox. If the side effect is an external call (charge a card, send an email), pass the event ID to that system as an idempotency key instead.

## Why `FOR UPDATE SKIP LOCKED`

```sql
SELECT id, event_id, event_type, payload
FROM outbox
WHERE sent_at IS NULL
ORDER BY id
LIMIT $1
FOR UPDATE SKIP LOCKED
```

- `FOR UPDATE` locks the claimed rows until the relay's transaction ends, so no other relay publishes them in the meantime. That is what keeps duplicates down to the crash case.
- `SKIP LOCKED` makes a second relay **skip** rows another relay holds instead of blocking on them. Relays become competing consumers of the outbox and you can run several for throughput or availability. `go run . happy` runs two relays against four concurrent writers and publishes 100 events for 100 orders, zero duplicates.
- If a relay dies, its locks vanish with its connection, so there are no leases or timeouts to manage.

## Things this example deliberately leaves out

- **Ordering.** With several relays, or a retried batch, events can arrive out of order. If consumers need per-aggregate order, run one relay, or partition by `aggregate_id` and have consumers check a version number.
- **Lock held during publish.** The relay holds row locks while it talks to the broker. Keep batches small. An alternative is a two-step claim (`UPDATE ... SET claimed_at` then publish outside the lock) at the cost of having to expire stale claims.
- **Cleanup.** Sent rows accumulate. Delete them on a schedule (`DELETE FROM outbox WHERE sent_at < now() - interval '7 days'`) or partition the table by time. The same goes for `inbox`, as long as you keep IDs longer than the broker's maximum redelivery window.
- **Polling vs. log tailing.** Polling is simple and portable. At high volume, change data capture (Debezium reading the Postgres WAL) can replace the relay and remove the polling latency.
- **A real broker.** Implement `Publisher` for NATS JetStream, Kafka or RabbitMQ with publisher confirms. `Publish` must return only once the broker has durably accepted the message, or the relay will mark rows sent that were never delivered.

## Files

| File | What it shows |
| --- | --- |
| [`schema.sql`](schema.sql) | `orders`, `outbox` (with a partial index on unsent rows), `inbox`, `customer_stats` |
| [`orders.go`](orders.go) | `PlaceOrder` (outbox) next to the two naive dual-write versions |
| [`relay.go`](relay.go) | Polling relay, `SKIP LOCKED`, crash injection |
| [`consumer.go`](consumer.go) | Idempotent consumer with the inbox table |
| [`broker.go`](broker.go) | `Publisher` interface and an in-memory broker that can be taken down |
| [`scenarios.go`](scenarios.go) | The `dualwrite`, `crash` and `happy` scenarios |
| [`outbox_test.go`](outbox_test.go) | Integration tests for the crash and competing-relay cases |
