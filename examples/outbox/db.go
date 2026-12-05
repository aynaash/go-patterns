package main

import (
	"context"
	_ "embed"
	"os"

	"github.com/jackc/pgx/v5/pgxpool"
)

//go:embed schema.sql
var schemaSQL string

const defaultDSN = "postgres://postgres:postgres@localhost:5432/outbox?sslmode=disable"

func dsn() string {
	if v := os.Getenv("DATABASE_URL"); v != "" {
		return v
	}
	return defaultDSN
}

// openDB connects, creates the schema if needed and empties every table so
// each scenario starts from zero.
func openDB(ctx context.Context) (*pgxpool.Pool, error) {
	db, err := pgxpool.New(ctx, dsn())
	if err != nil {
		return nil, err
	}
	if err := db.Ping(ctx); err != nil {
		db.Close()
		return nil, err
	}
	if _, err := db.Exec(ctx, schemaSQL); err != nil {
		db.Close()
		return nil, err
	}
	if _, err := db.Exec(ctx, `TRUNCATE orders, outbox, inbox, customer_stats RESTART IDENTITY`); err != nil {
		db.Close()
		return nil, err
	}
	return db, nil
}

func count(ctx context.Context, db *pgxpool.Pool, query string) int64 {
	var n int64
	if err := db.QueryRow(ctx, query).Scan(&n); err != nil {
		return -1
	}
	return n
}
