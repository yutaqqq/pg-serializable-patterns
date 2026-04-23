// Package phantom_read demonstrates the phantom read anomaly.
//
// A phantom read occurs when a transaction executes a range query twice and
// gets different rows because another transaction inserted (or deleted) rows
// matching the predicate in between.
//
// ASCII diagram:
//
//	T1: BEGIN (READ COMMITTED)
//	T1:   SELECT COUNT(*) WHERE amount > 100 → 2
//	                                           │
//	              T2: BEGIN
//	              T2:   INSERT order(amount=200)
//	              T2:   COMMIT
//	                                           │
//	T1:   SELECT COUNT(*) WHERE amount > 100 → 3  ← PHANTOM ROW!
//	T1: COMMIT
//
// Fix: use SERIALIZABLE — T1 will always count 2.
package phantom_read

import (
	"context"
	"fmt"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
)

// Setup creates the orders table and seeds two rows with amounts 50 and 150.
func Setup(ctx context.Context, db *pgxpool.Pool) error {
	_, err := db.Exec(ctx, `
		CREATE TABLE IF NOT EXISTS orders (
			id     SERIAL PRIMARY KEY,
			amount INT NOT NULL
		);
		TRUNCATE orders RESTART IDENTITY;
		INSERT INTO orders (amount) VALUES (50), (150);
	`)
	return err
}

// Result holds both counts T1 performed.
type Result struct {
	FirstCount  int
	SecondCount int
}

// ReproduceAtReadCommitted shows phantom rows appearing at READ COMMITTED.
func ReproduceAtReadCommitted(ctx context.Context, db *pgxpool.Pool) (Result, error) {
	t1, err := db.BeginTx(ctx, pgx.TxOptions{IsoLevel: pgx.ReadCommitted})
	if err != nil {
		return Result{}, fmt.Errorf("T1 begin: %w", err)
	}
	defer func() { _ = t1.Rollback(ctx) }()

	var first int
	if err := t1.QueryRow(ctx, "SELECT COUNT(*) FROM orders WHERE amount > 100").Scan(&first); err != nil {
		return Result{}, fmt.Errorf("T1 first count: %w", err)
	}

	// T2 inserts a new qualifying row and commits.
	if _, err := db.Exec(ctx, "INSERT INTO orders (amount) VALUES (200)"); err != nil {
		return Result{}, fmt.Errorf("T2 insert: %w", err)
	}

	var second int
	if err := t1.QueryRow(ctx, "SELECT COUNT(*) FROM orders WHERE amount > 100").Scan(&second); err != nil {
		return Result{}, fmt.Errorf("T1 second count: %w", err)
	}

	_ = t1.Commit(ctx)
	return Result{FirstCount: first, SecondCount: second}, nil
}

// FixWithSerializable shows SERIALIZABLE prevents phantom reads.
func FixWithSerializable(ctx context.Context, db *pgxpool.Pool) (Result, error) {
	t1, err := db.BeginTx(ctx, pgx.TxOptions{IsoLevel: pgx.Serializable})
	if err != nil {
		return Result{}, fmt.Errorf("T1 begin: %w", err)
	}
	defer func() { _ = t1.Rollback(ctx) }()

	var first int
	if err := t1.QueryRow(ctx, "SELECT COUNT(*) FROM orders WHERE amount > 100").Scan(&first); err != nil {
		return Result{}, fmt.Errorf("T1 first count: %w", err)
	}

	// T2 inserts a new qualifying row and commits.
	if _, err := db.Exec(ctx, "INSERT INTO orders (amount) VALUES (200)"); err != nil {
		return Result{}, fmt.Errorf("T2 insert: %w", err)
	}

	var second int
	if err := t1.QueryRow(ctx, "SELECT COUNT(*) FROM orders WHERE amount > 100").Scan(&second); err != nil {
		return Result{}, fmt.Errorf("T1 second count: %w", err)
	}

	_ = t1.Commit(ctx)
	return Result{FirstCount: first, SecondCount: second}, nil
}
