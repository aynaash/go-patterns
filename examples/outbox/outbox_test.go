package main

import (
	"context"
	"io"
	"log/slog"
	"os"
	"testing"
)

// These are integration tests. They run against DATABASE_URL and are skipped
// when it is not set:
//
//	docker compose up -d
//	DATABASE_URL=postgres://postgres:postgres@localhost:5432/outbox?sslmode=disable go test ./...
func testDB(t *testing.T) (context.Context, *slog.Logger) {
	t.Helper()
	if os.Getenv("DATABASE_URL") == "" {
		t.Skip("DATABASE_URL not set")
	}
	return context.Background(), slog.New(slog.NewTextHandler(io.Discard, nil))
}

func TestCrashBetweenPublishAndMarkSent(t *testing.T) {
	ctx, log := testDB(t)
	db, err := openDB(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()

	res, err := runCrash(ctx, db, log)
	if err != nil {
		t.Fatal(err)
	}
	want := Result{Orders: 3, Published: 6, Applied: 3, Duplicates: 3, StatsOrders: 3, Unsent: 0}
	if res != want {
		t.Fatalf("got  %v\nwant %v", res, want)
	}
}

func TestCompetingRelaysPublishOnce(t *testing.T) {
	ctx, log := testDB(t)
	db, err := openDB(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()

	res, err := runHappy(ctx, db, log)
	if err != nil {
		t.Fatal(err)
	}
	if res.Published != res.Orders || res.Applied != res.Orders || res.Duplicates != 0 || res.Unsent != 0 {
		t.Fatalf("unexpected result: %v", res)
	}
}
