package main

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
)

// ErrSimulatedCrash is returned by RelayBatch when CrashAfterPublish fires.
var ErrSimulatedCrash = errors.New("relay crashed after publish, before mark-sent")

// Relay polls the outbox and publishes unsent rows. Several relays can run at
// once: FOR UPDATE SKIP LOCKED hands each one a disjoint batch instead of
// making them queue behind each other's row locks.
type Relay struct {
	Name      string
	DB        *pgxpool.Pool
	Pub       Publisher
	BatchSize int
	Interval  time.Duration
	Log       *slog.Logger

	// CrashAfterPublish, when it returns true, makes RelayBatch die at the
	// worst possible moment: every message in the batch has been published,
	// but the rows have not been marked sent.
	CrashAfterPublish func() bool
}

type outboxRow struct {
	ID        int64
	EventID   string
	EventType string
	Payload   []byte
}

// Run relays batches until ctx is cancelled. A full batch is followed by
// another immediately; otherwise it sleeps for Interval.
func (r *Relay) Run(ctx context.Context) error {
	for {
		n, err := r.RelayBatch(ctx)
		if err != nil {
			if ctx.Err() != nil {
				return nil
			}
			r.Log.Warn("relay batch failed, will retry", "relay", r.Name, "err", err)
		}
		if n == r.BatchSize {
			continue
		}
		select {
		case <-ctx.Done():
			return nil
		case <-time.After(r.Interval):
		}
	}
}

// RelayBatch publishes at most BatchSize unsent rows and marks them sent.
//
// The whole batch runs in one transaction that holds row locks while it
// publishes. That is what makes a crash safe: if the process dies before
// COMMIT, Postgres rolls back, releases the locks, and the rows are still
// unsent, so the next relay publishes them again. At-least-once, never zero.
func (r *Relay) RelayBatch(ctx context.Context) (int, error) {
	conn, err := r.DB.Acquire(ctx)
	if err != nil {
		return 0, err
	}
	defer conn.Release() // safe even after Hijack

	tx, err := conn.Begin(ctx)
	if err != nil {
		return 0, err
	}
	defer tx.Rollback(ctx) // no-op after Commit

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
	if len(batch) == 0 {
		return 0, nil
	}

	ids := make([]int64, 0, len(batch))
	for _, row := range batch {
		msg := Message{ID: row.EventID, Type: row.EventType, Payload: row.Payload}
		if err := r.Pub.Publish(ctx, msg); err != nil {
			// Rows published earlier in this batch will be published again on
			// the next attempt. That is the at-least-once trade-off.
			return 0, fmt.Errorf("publish %s: %w", row.EventID, err)
		}
		ids = append(ids, row.ID)
	}

	if r.CrashAfterPublish != nil && r.CrashAfterPublish() {
		// Simulate kill -9: drop the TCP connection without COMMIT. The server
		// sees the client vanish and aborts the transaction, exactly as it
		// would if this process had died.
		_ = conn.Hijack().Close(context.Background())
		r.Log.Error("relay crashed", "relay", r.Name, "published", len(ids), "marked_sent", 0)
		return 0, ErrSimulatedCrash
	}

	if _, err := tx.Exec(ctx, `UPDATE outbox SET sent_at = now() WHERE id = ANY($1)`, ids); err != nil {
		return 0, err
	}
	if err := tx.Commit(ctx); err != nil {
		return 0, err
	}
	r.Log.Info("relayed batch", "relay", r.Name, "count", len(ids))
	return len(ids), nil
}
