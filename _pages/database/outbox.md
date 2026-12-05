---
layout: default
title: Transactional Outbox
description: "Transactional Outbox in Go: change database state and publish an event atomically, without two-phase commit, using Postgres and FOR UPDATE SKIP LOCKED."
nav_order: 2
parent: Database Patterns
permalink: /database/outbox
---

# Transactional Outbox

**Transactional Outbox** solves the *dual-write problem*: a service must change its database **and** publish an event, and the two must both happen or neither. Instead of writing to the broker directly, the service writes the event into an `outbox` table in the **same local transaction** as the business change. A separate relay copies outbox rows to the broker.

A runnable version with Postgres, a crash demo and tests lives in [`examples/outbox`](https://github.com/aynaash/go-patterns/tree/main/examples/outbox).

## Applicability

 - A state change must be announced to other services (order placed, payment captured, user deleted)
 - Losing an event, or announcing a change that never committed, would leave systems inconsistent
 - Your broker does not take part in database transactions (Kafka, NATS, SQS, Redis and most others do not support XA)
 - Consumers can be made idempotent, because delivery becomes **at-least-once**

## The problem

```go
db.Exec(ctx, `INSERT INTO orders ...`) // write #1
broker.Publish(ctx, event)             // write #2: a crash here loses the event
```

Swap the lines and a failed insert leaves a *ghost event* for an order that does not exist. In-memory retries die with the process, compensation is a third write that can fail too, and two-phase commit is unsupported by most brokers and couples both systems' availability.

The outbox does not make the broker more durable or more available. It makes the state change and the record of the owed event **one atomic write**.

```mermaid
sequenceDiagram
    participant S as Service
    participant DB as Postgres
    participant R as Relay
    participant B as Broker
    participant C as Consumer
    S->>DB: BEGIN; INSERT orders; INSERT outbox; COMMIT
    R->>DB: SELECT ... FOR UPDATE SKIP LOCKED
    R->>B: Publish(event_id, payload)
    R->>DB: UPDATE outbox SET sent_at = now(); COMMIT
    B->>C: deliver (at least once)
    C->>C: INSERT inbox ON CONFLICT DO NOTHING + apply, one tx
```

## Example: write side

```go
func (s *OrderService) PlaceOrder(ctx context.Context, customerID string, totalCents int64) (int64, error) {
	tx, err := s.db.Begin(ctx)
	if err != nil {
		return 0, err
	}
	defer tx.Rollback(ctx) // no-op after Commit

	var orderID int64
	if err := tx.QueryRow(ctx,
		`INSERT INTO orders (customer_id, total_cents) VALUES ($1, $2) RETURNING id`,
		customerID, totalCents,
	).Scan(&orderID); err != nil {
		return 0, err
	}

	payload, _ := json.Marshal(OrderPlaced{OrderID: orderID, CustomerID: customerID, TotalCents: totalCents})
	if _, err := tx.Exec(ctx,
		`INSERT INTO outbox (aggregate_id, event_type, payload) VALUES ($1, $2, $3)`,
		strconv.FormatInt(orderID, 10), "order.placed", payload,
	); err != nil {
		return 0, err
	}
	return orderID, tx.Commit(ctx) // both rows, or neither
}
```

## Example: relay

`FOR UPDATE` keeps claimed rows away from other relays until this transaction ends; `SKIP LOCKED` lets several relays run side by side, each taking different rows instead of waiting.

```go
func (r *Relay) RelayBatch(ctx context.Context) (int, error) {
	tx, err := r.DB.Begin(ctx)
	if err != nil {
		return 0, err
	}
	defer tx.Rollback(ctx)

	rows, err := tx.Query(ctx, `
		SELECT id, event_id::text, event_type, payload
		FROM outbox
		WHERE sent_at IS NULL
		ORDER BY id
		LIMIT $1
		FOR UPDATE SKIP LOCKED`, r.BatchSize)
	if err != nil {
		return 0, err
	}
	batch, err := pgx.CollectRows(rows, pgx.RowToStructByPos[outboxRow])
	if err != nil {
		return 0, err
	}

	ids := make([]int64, 0, len(batch))
	for _, row := range batch {
		if err := r.Pub.Publish(ctx, Message{ID: row.EventID, Type: row.EventType, Payload: row.Payload}); err != nil {
			return 0, err // rollback: rows stay unsent and are retried
		}
		ids = append(ids, row.ID)
	}
	// A crash here means published but not marked: the next relay publishes again.
	if _, err := tx.Exec(ctx, `UPDATE outbox SET sent_at = now() WHERE id = ANY($1)`, ids); err != nil {
		return 0, err
	}
	return len(ids), tx.Commit(ctx)
}
```

## Example: idempotent consumer (inbox)

The relay can publish the same event twice, so the consumer records each event ID in the same transaction as its side effect.

```go
func (c *Consumer) Handle(ctx context.Context, m Message) error {
	tx, err := c.DB.Begin(ctx)
	if err != nil {
		return err
	}
	defer tx.Rollback(ctx)

	tag, err := tx.Exec(ctx, `INSERT INTO inbox (event_id) VALUES ($1) ON CONFLICT DO NOTHING`, m.ID)
	if err != nil {
		return err
	}
	if tag.RowsAffected() == 0 {
		return nil // duplicate delivery, already applied
	}

	// ... apply the side effect with tx ...
	return tx.Commit(ctx)
}
```

## Trade-offs

 - **At-least-once, not exactly-once.** Duplicates replace lost events; the inbox (or an idempotency key) makes them harmless.
 - **Latency.** Events leave on the next poll, not immediately. Change data capture (e.g. Debezium on the WAL) removes polling at the cost of more infrastructure.
 - **Ordering.** Multiple relays or retries can reorder events. Use one relay, or partition by aggregate and version events, if consumers need order.
 - **Housekeeping.** Delete or partition old `outbox` and `inbox` rows.
