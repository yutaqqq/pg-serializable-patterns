// Package dirty_read demonstrates that PostgreSQL prevents dirty reads.
//
// A dirty read occurs when a transaction reads data written by a concurrent
// uncommitted transaction. PostgreSQL does NOT support dirty reads — even at
// READ UNCOMMITTED level it behaves like READ COMMITTED.
//
// ASCII diagram — attempted dirty read:
//
//	T1: BEGIN (READ UNCOMMITTED)
//	T1:   UPDATE accounts SET balance = 0 WHERE id = 1   ← not committed
//	                                                    │
//	                              T2: BEGIN (READ UNCOMMITTED)
//	                              T2:   SELECT balance    → 100 ✓ (protected!)
//	                              T2: COMMIT
//	T1: ROLLBACK
//
// Even though T1 wrote balance=0, T2 reads the original value 100
// because PostgreSQL never exposes uncommitted data.
package dirty_read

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

// Result holds what T2 observed during the dirty-read attempt.
type Result struct {
	// BalanceSeenByT2 is what T2 read while T1 had an uncommitted UPDATE.
	// In PostgreSQL this will always equal the committed value (100), never 0.
	BalanceSeenByT2 int
}

// AttemptDirtyRead tries to let T2 observe T1's uncommitted write.
// PostgreSQL prevents this: T2 always sees the last committed value.
//
// Returns the balance T2 observed and an error if the scenario fails.
func AttemptDirtyRead(ctx context.Context, db *pgxpool.Pool) (Result, error) {
	// T1 begins, writes balance=0, does NOT commit yet.
	t1, err := db.BeginTx(ctx, pgx.TxOptions{IsoLevel: pgx.ReadUncommitted})
	if err != nil {
		return Result{}, fmt.Errorf("T1 begin: %w", err)
	}
	defer func() { _ = t1.Rollback(ctx) }()

	if _, err := t1.Exec(ctx, "UPDATE accounts SET balance = 0 WHERE id = 1"); err != nil {
		return Result{}, fmt.Errorf("T1 update: %w", err)
	}

	// T2 reads — should NOT see T1's uncommitted write.
	var balance int
	err = db.QueryRow(ctx, "SELECT balance FROM accounts WHERE id = 1").Scan(&balance)
	if err != nil {
		return Result{}, fmt.Errorf("T2 read: %w", err)
	}

	// T1 rolls back — the dirty write disappears.
	if err := t1.Rollback(ctx); err != nil {
		return Result{}, fmt.Errorf("T1 rollback: %w", err)
	}

	return Result{BalanceSeenByT2: balance}, nil
}
