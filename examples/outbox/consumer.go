package main

import (
	"context"
	"encoding/json"
	"fmt"
	"log/slog"
	"sync/atomic"

	"github.com/jackc/pgx/v5/pgxpool"
)

// Consumer applies OrderPlaced events to customer_stats. Delivery is
// at-least-once, so it must be idempotent: it records each event ID in the
// inbox table in the same transaction as the side effect.
type Consumer struct {
	DB  *pgxpool.Pool
	Log *slog.Logger

	Applied    atomic.Int64
	Duplicates atomic.Int64
}

// Handle applies m at most once, no matter how many times it is delivered.
//
// If two copies of the same event arrive concurrently, the second INSERT
// blocks on the inbox primary key until the first transaction commits, then
// inserts nothing. If the first one rolls back instead, the second proceeds.
// Either way the effect happens exactly once.
func (c *Consumer) Handle(ctx context.Context, m Message) (applied bool, err error) {
	tx, err := c.DB.Begin(ctx)
	if err != nil {
		return false, err
	}
	defer tx.Rollback(ctx)

	tag, err := tx.Exec(ctx, `INSERT INTO inbox (event_id) VALUES ($1) ON CONFLICT DO NOTHING`, m.ID)
	if err != nil {
		return false, fmt.Errorf("inbox insert: %w", err)
	}
	if tag.RowsAffected() == 0 {
		c.Duplicates.Add(1)
		c.Log.Info("duplicate ignored", "event_id", m.ID)
		return false, nil
	}

	var ev OrderPlaced
	if err := json.Unmarshal(m.Payload, &ev); err != nil {
		return false, fmt.Errorf("decode %s: %w", m.ID, err)
	}
	_, err = tx.Exec(ctx, `
		INSERT INTO customer_stats (customer_id, order_count, total_cents)
		VALUES ($1, 1, $2)
		ON CONFLICT (customer_id) DO UPDATE
		SET order_count = customer_stats.order_count + 1,
		    total_cents = customer_stats.total_cents + EXCLUDED.total_cents`,
		ev.CustomerID, ev.TotalCents)
	if err != nil {
		return false, fmt.Errorf("apply %s: %w", m.ID, err)
	}

	if err := tx.Commit(ctx); err != nil {
		return false, err
	}
	c.Applied.Add(1)
	c.Log.Debug("event applied", "event_id", m.ID, "order_id", ev.OrderID)
	return true, nil
}

// Run consumes until msgs is closed. A real consumer would ack only after
// Handle succeeds and let the broker redeliver on error.
func (c *Consumer) Run(ctx context.Context, msgs <-chan Message) {
	for m := range msgs {
		if _, err := c.Handle(ctx, m); err != nil {
			c.Log.Error("handle failed", "event_id", m.ID, "err", err)
		}
	}
}
