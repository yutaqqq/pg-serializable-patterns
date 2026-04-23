// Package nonrepeatable_read demonstrates the non-repeatable read anomaly.
//
// A non-repeatable read occurs when a transaction reads the same row twice
// and gets different values because another transaction modified and committed
// the row in between.
//
// ASCII diagram:
//
//	T1: BEGIN (READ COMMITTED)
//	T1:   SELECT balance → 100
//	                            │
//	              T2: BEGIN
//	              T2:   UPDATE balance = 50
//	              T2:   COMMIT
//	                            │
//	T1:   SELECT balance → 50   ← CHANGED! (non-repeatable read)
//	T1: COMMIT
//
// Fix: use REPEATABLE READ or SERIALIZABLE — T1 will always see 100.
package nonrepeatable_read

import (
	"context"
	"fmt"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
)

// Setup creates the accounts table and seeds one row with balance 100.
func Setup(ctx context.Context, db *pgxpool.Pool) error {
	_, err := db.Exec(ctx, `
		CREATE TABLE IF NOT EXISTS accounts (
			id      SERIAL PRIMARY KEY,
			balance INT NOT NULL
		);
		TRUNCATE accounts RESTART IDENTITY;
		INSERT INTO accounts (balance) VALUES (100);
	`)
	return err
}

// Result captures both reads T1 performed.
type Result struct {
	FirstRead  int
	SecondRead int
}

// ReproduceAtReadCommitted demonstrates the non-repeatable read anomaly.
// T1 runs at READ COMMITTED; T2 commits a change between T1's two reads.
func ReproduceAtReadCommitted(ctx context.Context, db *pgxpool.Pool) (Result, error) {
	t1, err := db.BeginTx(ctx, pgx.TxOptions{IsoLevel: pgx.ReadCommitted})
	if err != nil {
		return Result{}, fmt.Errorf("T1 begin: %w", err)
	}
	defer func() { _ = t1.Rollback(ctx) }()

	// T1 first read
	var first int
	if err := t1.QueryRow(ctx, "SELECT balance FROM accounts WHERE id = 1").Scan(&first); err != nil {
		return Result{}, fmt.Errorf("T1 first read: %w", err)
	}

	// T2 commits a change concurrently
	if err := commitUpdate(ctx, db, 50); err != nil {
		return Result{}, fmt.Errorf("T2 commit: %w", err)
	}

	// T1 second read — at READ COMMITTED it sees T2's committed change
	var second int
	if err := t1.QueryRow(ctx, "SELECT balance FROM accounts WHERE id = 1").Scan(&second); err != nil {
		return Result{}, fmt.Errorf("T1 second read: %w", err)
	}

	_ = t1.Commit(ctx)
	return Result{FirstRead: first, SecondRead: second}, nil
}

// FixWithRepeatableRead shows that REPEATABLE READ prevents the anomaly.
// Both reads return the same value despite T2's committed change.
func FixWithRepeatableRead(ctx context.Context, db *pgxpool.Pool) (Result, error) {
	t1, err := db.BeginTx(ctx, pgx.TxOptions{IsoLevel: pgx.RepeatableRead})
	if err != nil {
		return Result{}, fmt.Errorf("T1 begin: %w", err)
	}
	defer func() { _ = t1.Rollback(ctx) }()

	var first int
	if err := t1.QueryRow(ctx, "SELECT balance FROM accounts WHERE id = 1").Scan(&first); err != nil {
		return Result{}, fmt.Errorf("T1 first read: %w", err)
	}

	if err := commitUpdate(ctx, db, 50); err != nil {
		return Result{}, fmt.Errorf("T2 commit: %w", err)
	}

	var second int
	if err := t1.QueryRow(ctx, "SELECT balance FROM accounts WHERE id = 1").Scan(&second); err != nil {
		return Result{}, fmt.Errorf("T1 second read: %w", err)
	}

	_ = t1.Commit(ctx)
	return Result{FirstRead: first, SecondRead: second}, nil
}

func commitUpdate(ctx context.Context, db *pgxpool.Pool, newBalance int) error {
	_, err := db.Exec(ctx, "UPDATE accounts SET balance = $1 WHERE id = 1", newBalance)
	return err
}
