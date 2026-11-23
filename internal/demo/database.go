package demo

import (
	"context"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
)

func OpenDatabase(ctx context.Context, dsn string) (*pgxpool.Pool, error) {
	db, err := pgxpool.New(ctx, dsn)
	if err != nil {
		return nil, err
	}
	err = pgx.BeginTxFunc(ctx, db, pgx.TxOptions{}, func(tx pgx.Tx) error {
		if _, err := tx.Exec(ctx, "SELECT pg_advisory_xact_lock($1)", int64(0x547261636544656d)); err != nil {
			return err
		}
		_, err := tx.Exec(ctx, `
            CREATE SCHEMA IF NOT EXISTS traceflow_demo;
            CREATE TABLE IF NOT EXISTS traceflow_demo.orders (
                order_id TEXT PRIMARY KEY, quantity INTEGER NOT NULL, scenario TEXT NOT NULL
            );
            CREATE TABLE IF NOT EXISTS traceflow_demo.order_effects (
                worker TEXT NOT NULL, order_id TEXT NOT NULL, quantity INTEGER NOT NULL,
                PRIMARY KEY (worker, order_id)
            );
            CREATE TABLE IF NOT EXISTS traceflow_demo.inventory_crashes (
                order_id TEXT PRIMARY KEY
            );
        `)
		return err
	})
	if err != nil {
		db.Close()
		return nil, err
	}
	return db, nil
}

func insertOrder(ctx context.Context, db *pgxpool.Pool, order Order) error {
	if order.Scenario == DatabaseFailure {
		failedCtx, cancel := context.WithTimeout(ctx, 500*time.Millisecond)
		defer cancel()
		// In the order container this loopback port has no listener. The
		// request exercises a real failed connection without touching the
		// database used by the rest of the stack.
		connection, err := pgx.Connect(failedCtx, "postgres://127.0.0.1:1/traceflow?sslmode=disable")
		if err != nil {
			return err
		}
		defer connection.Close(failedCtx)
		_, err = connection.Exec(failedCtx, "SELECT 1")
		return err
	}
	_, err := db.Exec(ctx, "INSERT INTO traceflow_demo.orders (order_id, quantity, scenario) VALUES ($1, $2, $3)",
		order.OrderID, order.Quantity, order.Scenario)
	return err
}
