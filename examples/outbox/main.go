// Command outbox demonstrates the transactional outbox pattern with
// Postgres: atomic state change plus event, a polling relay using
// FOR UPDATE SKIP LOCKED, and an idempotent consumer with an inbox table.
//
// Usage:
//
//	go run . dualwrite   # why naive "write DB, then publish" breaks
//	go run . happy       # concurrent writers, two competing relays
//	go run . crash       # relay dies between publish and mark-sent
package main

import (
	"context"
	"fmt"
	"log/slog"
	"os"
	"os/signal"
)

func main() {
	if len(os.Args) != 2 {
		fmt.Fprintln(os.Stderr, "usage: go run . [dualwrite|happy|crash]")
		os.Exit(2)
	}
	ctx, cancel := signal.NotifyContext(context.Background(), os.Interrupt)
	defer cancel()

	if err := run(ctx, os.Args[1]); err != nil {
		fmt.Fprintln(os.Stderr, "error:", err)
		os.Exit(1)
	}
}

func run(ctx context.Context, scenario string) error {
	level := slog.LevelDebug // show every delivery
	if scenario == "happy" {
		level = slog.LevelInfo // 100 deliveries is too much to read
	}
	log := slog.New(slog.NewTextHandler(os.Stdout, &slog.HandlerOptions{
		Level: level,
		ReplaceAttr: func(_ []string, a slog.Attr) slog.Attr {
			if a.Key == slog.TimeKey {
				return slog.Attr{} // keep output short
			}
			return a
		},
	}))

	db, err := openDB(ctx)
	if err != nil {
		return fmt.Errorf("connect to %s: %w (is Postgres running? try: docker compose up -d)", dsn(), err)
	}
	defer db.Close()

	switch scenario {
	case "dualwrite":
		return runDualWrite(ctx, db, log)
	case "happy":
		res, err := runHappy(ctx, db, log)
		if err != nil {
			return err
		}
		fmt.Println("\nRESULT:", res)
		fmt.Println("Every order was published exactly once: SKIP LOCKED kept the two relays off each other's rows.")
	case "crash":
		res, err := runCrash(ctx, db, log)
		if err != nil {
			return err
		}
		fmt.Println("\nRESULT:", res)
		fmt.Printf("The broker delivered %d messages for %d orders. Without the inbox, customer_stats would count %d orders.\n",
			res.Published, res.Orders, res.Published)
	default:
		return fmt.Errorf("unknown scenario %q", scenario)
	}
	return nil
}
