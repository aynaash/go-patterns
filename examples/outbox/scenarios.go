package main

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"sync"
	"sync/atomic"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
)

// Result summarises a scenario so main can print it and tests can assert it.
type Result struct {
	Orders      int64 // rows in orders
	Published   int64 // messages the broker accepted, duplicates included
	Applied     int64 // events the consumer applied
	Duplicates  int64 // deliveries the inbox rejected
	StatsOrders int64 // SUM(order_count) in customer_stats
	Unsent      int64 // outbox rows still waiting
}

func (r Result) String() string {
	return fmt.Sprintf(
		"orders=%d published=%d applied=%d duplicates_ignored=%d customer_stats.order_count=%d outbox_unsent=%d",
		r.Orders, r.Published, r.Applied, r.Duplicates, r.StatsOrders, r.Unsent)
}

func collect(ctx context.Context, db *pgxpool.Pool, b *MemoryBroker, c *Consumer) Result {
	return Result{
		Orders:      count(ctx, db, `SELECT count(*) FROM orders`),
		Published:   b.Published(),
		Applied:     c.Applied.Load(),
		Duplicates:  c.Duplicates.Load(),
		StatsOrders: count(ctx, db, `SELECT coalesce(sum(order_count), 0) FROM customer_stats`),
		Unsent:      count(ctx, db, `SELECT count(*) FROM outbox WHERE sent_at IS NULL`),
	}
}

// startConsumer runs a consumer on b and returns a func that closes the
// broker and waits for the consumer to drain it.
func startConsumer(ctx context.Context, db *pgxpool.Pool, b *MemoryBroker, log *slog.Logger) (*Consumer, func()) {
	c := &Consumer{DB: db, Log: log.With("component", "consumer")}
	done := make(chan struct{})
	go func() { c.Run(ctx, b.Messages()); close(done) }()
	return c, func() { b.Close(); <-done }
}

// runCrash: the relay publishes a batch, then dies before marking it sent.
// The restarted relay publishes the same events again; the inbox drops them.
func runCrash(ctx context.Context, db *pgxpool.Pool, log *slog.Logger) (Result, error) {
	svc := &OrderService{db: db}
	broker := NewMemoryBroker(64)
	consumer, stop := startConsumer(ctx, db, broker, log)

	for i, cust := range []string{"alice", "bob", "alice"} {
		if _, err := svc.PlaceOrder(ctx, cust, int64(1000*(i+1))); err != nil {
			return Result{}, err
		}
	}
	log.Info("placed 3 orders; each wrote an order row and an outbox row in one transaction")

	crashing := &Relay{
		Name: "relay-1", DB: db, Pub: broker, BatchSize: 10, Log: log,
		CrashAfterPublish: func() bool { return true },
	}
	if _, err := crashing.RelayBatch(ctx); !errors.Is(err, ErrSimulatedCrash) {
		return Result{}, fmt.Errorf("expected simulated crash, got %v", err)
	}
	log.Info("after crash", "outbox_unsent", count(ctx, db, `SELECT count(*) FROM outbox WHERE sent_at IS NULL`))

	restarted := &Relay{Name: "relay-1-restarted", DB: db, Pub: broker, BatchSize: 10, Log: log}
	if _, err := restarted.RelayBatch(ctx); err != nil {
		return Result{}, err
	}

	stop()
	return collect(ctx, db, broker, consumer), nil
}

// runHappy: several writers and two competing relays. SKIP LOCKED gives each
// relay its own rows, so nothing is published twice when nothing crashes.
func runHappy(ctx context.Context, db *pgxpool.Pool, log *slog.Logger) (Result, error) {
	const writers, perWriter = 4, 25
	svc := &OrderService{db: db}
	broker := NewMemoryBroker(writers * perWriter)
	consumer, stop := startConsumer(ctx, db, broker, log)

	relayCtx, cancelRelays := context.WithCancel(ctx)
	var relays sync.WaitGroup
	for _, name := range []string{"relay-a", "relay-b"} {
		r := &Relay{Name: name, DB: db, Pub: broker, BatchSize: 5, Interval: 20 * time.Millisecond, Log: log}
		relays.Add(1)
		go func() { defer relays.Done(); _ = r.Run(relayCtx) }()
	}

	var wg sync.WaitGroup
	var failed atomic.Int64
	for w := range writers {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for i := range perWriter {
				if _, err := svc.PlaceOrder(ctx, fmt.Sprintf("customer-%d", w), int64(100+i)); err != nil {
					failed.Add(1)
				}
			}
		}()
	}
	wg.Wait()
	if n := failed.Load(); n > 0 {
		cancelRelays()
		return Result{}, fmt.Errorf("%d orders failed", n)
	}

	// Wait for the relays to drain the outbox.
	deadline := time.Now().Add(10 * time.Second)
	for count(ctx, db, `SELECT count(*) FROM outbox WHERE sent_at IS NULL`) > 0 {
		if time.Now().After(deadline) {
			cancelRelays()
			return Result{}, errors.New("outbox did not drain")
		}
		time.Sleep(10 * time.Millisecond)
	}
	cancelRelays()
	relays.Wait()
	stop()
	return collect(ctx, db, broker, consumer), nil
}

// runDualWrite shows both naive orderings failing, then the outbox surviving
// the same broker outage.
func runDualWrite(ctx context.Context, db *pgxpool.Pool, log *slog.Logger) error {
	svc := &OrderService{db: db}
	broker := NewMemoryBroker(16)

	fmt.Println("\n--- naive #1: commit order, then publish (broker is down) ---")
	broker.SetDown(true)
	_, err := svc.PlaceOrderDBFirst(ctx, broker, "alice", 1000)
	fmt.Printf("error: %v\n", err)
	fmt.Printf("orders=%d published=%d  -> the order exists, nobody will ever hear about it\n",
		count(ctx, db, `SELECT count(*) FROM orders`), broker.Published())
	broker.SetDown(false)

	fmt.Println("\n--- naive #2: publish, then insert order (insert fails a CHECK) ---")
	err = svc.PlaceOrderPublishFirst(ctx, broker, "bob", 0)
	fmt.Printf("error: %v\n", err)
	fmt.Printf("orders for bob=%d published=%d  -> consumers were told about an order that does not exist\n",
		count(ctx, db, `SELECT count(*) FROM orders WHERE customer_id = 'bob'`), broker.Published())

	fmt.Println("\n--- outbox: same broker outage ---")
	broker = NewMemoryBroker(16)
	broker.SetDown(true)
	id, err := svc.PlaceOrder(ctx, "carol", 3000)
	if err != nil {
		return err
	}
	fmt.Printf("PlaceOrder(%d) succeeded even though the broker is down\n", id)
	relay := &Relay{Name: "relay", DB: db, Pub: broker, BatchSize: 10, Log: log}
	_, err = relay.RelayBatch(ctx)
	fmt.Printf("relay while broker down: %v (row stays unsent=%d)\n",
		err, count(ctx, db, `SELECT count(*) FROM outbox WHERE sent_at IS NULL`))
	broker.SetDown(false)
	n, err := relay.RelayBatch(ctx)
	if err != nil {
		return err
	}
	fmt.Printf("relay after broker recovers: published %d, unsent=%d  -> late, but not lost\n",
		n, count(ctx, db, `SELECT count(*) FROM outbox WHERE sent_at IS NULL`))
	return nil
}
