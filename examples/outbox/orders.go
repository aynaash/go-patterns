package main

import (
	"context"
	"encoding/json"
	"fmt"
	"strconv"

	"github.com/jackc/pgx/v5/pgxpool"
)

// OrderPlaced is the event payload.
type OrderPlaced struct {
	OrderID    int64  `json:"order_id"`
	CustomerID string `json:"customer_id"`
	TotalCents int64  `json:"total_cents"`
}

const eventOrderPlaced = "order.placed"

type OrderService struct {
	db *pgxpool.Pool
}

// PlaceOrder is the outbox pattern's write side. The order row and the event
// row go into ONE local transaction, so Postgres guarantees both exist or
// neither does. No broker is involved here at all, so a broker outage cannot
// fail or half-complete the request.
func (s *OrderService) PlaceOrder(ctx context.Context, customerID string, totalCents int64) (int64, error) {
	tx, err := s.db.Begin(ctx)
	if err != nil {
		return 0, err
	}
	defer tx.Rollback(ctx) // no-op after Commit

	var orderID int64
	err = tx.QueryRow(ctx,
		`INSERT INTO orders (customer_id, total_cents) VALUES ($1, $2) RETURNING id`,
		customerID, totalCents,
	).Scan(&orderID)
	if err != nil {
		return 0, fmt.Errorf("insert order: %w", err)
	}

	payload, err := json.Marshal(OrderPlaced{OrderID: orderID, CustomerID: customerID, TotalCents: totalCents})
	if err != nil {
		return 0, err
	}
	_, err = tx.Exec(ctx,
		`INSERT INTO outbox (aggregate_id, event_type, payload) VALUES ($1, $2, $3)`,
		strconv.FormatInt(orderID, 10), eventOrderPlaced, payload,
	)
	if err != nil {
		return 0, fmt.Errorf("insert outbox: %w", err)
	}

	return orderID, tx.Commit(ctx)
}

// PlaceOrderDBFirst is the naive dual write the outbox replaces: commit, then
// publish. If the process dies or the broker is down between the two steps,
// the order exists and the event is gone for good. Nothing records that it
// was ever owed.
func (s *OrderService) PlaceOrderDBFirst(ctx context.Context, pub Publisher, customerID string, totalCents int64) (int64, error) {
	var orderID int64
	err := s.db.QueryRow(ctx,
		`INSERT INTO orders (customer_id, total_cents) VALUES ($1, $2) RETURNING id`,
		customerID, totalCents,
	).Scan(&orderID)
	if err != nil {
		return 0, err
	}
	// <-- a crash here loses the event

	payload, _ := json.Marshal(OrderPlaced{OrderID: orderID, CustomerID: customerID, TotalCents: totalCents})
	if err := pub.Publish(ctx, Message{ID: fmt.Sprintf("naive-%d", orderID), Type: eventOrderPlaced, Payload: payload}); err != nil {
		return orderID, fmt.Errorf("order %d committed but event lost: %w", orderID, err)
	}
	return orderID, nil
}

// PlaceOrderPublishFirst is the other naive ordering: publish, then write. If
// the write fails, consumers have already been told about an order that does
// not exist (a "ghost" event), and you cannot unsend a message.
func (s *OrderService) PlaceOrderPublishFirst(ctx context.Context, pub Publisher, customerID string, totalCents int64) error {
	payload, _ := json.Marshal(OrderPlaced{CustomerID: customerID, TotalCents: totalCents})
	if err := pub.Publish(ctx, Message{ID: "naive-ghost", Type: eventOrderPlaced, Payload: payload}); err != nil {
		return err
	}
	// <-- a crash here, or a failed INSERT, leaves a ghost event behind

	_, err := s.db.Exec(ctx,
		`INSERT INTO orders (customer_id, total_cents) VALUES ($1, $2)`,
		customerID, totalCents,
	)
	if err != nil {
		return fmt.Errorf("event already published but order not saved: %w", err)
	}
	return nil
}
