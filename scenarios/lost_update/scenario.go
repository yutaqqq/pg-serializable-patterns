// Package lost_update demonstrates the lost update anomaly.
//
// A lost update occurs when two transactions both read a value, compute a new
// value based on the read, and write it back. The second write overwrites the
// first, "losing" that update.
//
// ASCII diagram:
//
//	T1 (READ COMMITTED)         T2 (READ COMMITTED)
//	BEGIN                       BEGIN
//	SELECT balance → 100        SELECT balance → 100
//	  newBalance = 100 - 10       newBalance = 100 - 20
//	UPDATE balance = 90
//	COMMIT
//	                            UPDATE balance = 80   ← T1's deduction LOST!
//	                            COMMIT
//
//	Expected: 70   Actual: 80
//
// Fix A: SELECT FOR UPDATE — T2 blocks until T1 commits, then reads 90.
// Fix B: Atomic UPDATE SET balance = balance - 20 (no read-modify-write).
package lost_update

import (
	"context"
	"fmt"
	"sync"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
)

// Setup creates the accounts table with one account with balance 100.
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

// Balance returns the current balance of account 1.
func Balance(ctx context.Context, db *pgxpool.Pool) (int, error) {
	var b int
	err := db.QueryRow(ctx, "SELECT balance FROM accounts WHERE id = 1").Scan(&b)
	return b, err
}

// ReproduceLostUpdate runs two concurrent read-modify-write cycles without locking.
// T1 deducts 10, T2 deducts 20. Expected final: 70. Actual (anomaly): 80.
func ReproduceLostUpdate(ctx context.Context, db *pgxpool.Pool) error {
	t1Ready := make(chan struct{})
	t2Read := make(chan struct{})

	var wg sync.WaitGroup
	errCh := make(chan error, 2)

	// T1: deduct 10
	wg.Add(1)
	go func() {
		defer wg.Done()
		errCh <- execTx(ctx, db, pgx.ReadCommitted, func(ctx context.Context, t pgx.Tx) error {
			var bal int
			if err := t.QueryRow(ctx, "SELECT balance FROM accounts WHERE id = 1").Scan(&bal); err != nil {
				return err
			}
			close(t1Ready)
			<-t2Read // wait for T2 to read too

			_, err := t.Exec(ctx, "UPDATE accounts SET balance = $1 WHERE id = 1", bal-10)
			return err
		})
	}()

	// T2: deduct 20
	wg.Add(1)
	go func() {
		defer wg.Done()
		errCh <- execTx(ctx, db, pgx.ReadCommitted, func(ctx context.Context, t pgx.Tx) error {
			<-t1Ready // wait for T1 to read
			var bal int
			if err := t.QueryRow(ctx, "SELECT balance FROM accounts WHERE id = 1").Scan(&bal); err != nil {
				return err
			}
			close(t2Read)
			_, err := t.Exec(ctx, "UPDATE accounts SET balance = $1 WHERE id = 1", bal-20)
			return err
		})
	}()

	wg.Wait()
	close(errCh)

	for err := range errCh {
		if err != nil {
			return err
		}
	}
	return nil
}

// FixWithSelectForUpdate prevents lost update by locking the row at read time.
// T2 blocks on SELECT FOR UPDATE until T1 commits, then reads the updated value.
func FixWithSelectForUpdate(ctx context.Context, db *pgxpool.Pool) error {
	var wg sync.WaitGroup
	errCh := make(chan error, 2)

	deduct := func(amount int) {
		defer wg.Done()
		errCh <- execTx(ctx, db, pgx.ReadCommitted, func(ctx context.Context, t pgx.Tx) error {
			var bal int
			// FOR UPDATE locks the row — concurrent deductions serialize correctly.
			if err := t.QueryRow(ctx, "SELECT balance FROM accounts WHERE id = 1 FOR UPDATE").Scan(&bal); err != nil {
				return err
			}
			if bal < amount {
				return fmt.Errorf("insufficient balance: %d < %d", bal, amount)
			}
			_, err := t.Exec(ctx, "UPDATE accounts SET balance = $1 WHERE id = 1", bal-amount)
			return err
		})
	}

	wg.Add(2)
	go deduct(10)
	go deduct(20)
	wg.Wait()
	close(errCh)

	for err := range errCh {
		if err != nil {
			return err
		}
	}
	return nil
}

// FixWithAtomicUpdate prevents lost update using an atomic SET balance = balance - n.
// No read step — no window for another transaction to interfere.
func FixWithAtomicUpdate(ctx context.Context, db *pgxpool.Pool) error {
	var wg sync.WaitGroup
	errCh := make(chan error, 2)

	deduct := func(amount int) {
		defer wg.Done()
		_, err := db.Exec(ctx, "UPDATE accounts SET balance = balance - $1 WHERE id = 1", amount)
		errCh <- err
	}

	wg.Add(2)
	go deduct(10)
	go deduct(20)
	wg.Wait()
	close(errCh)

	for err := range errCh {
		if err != nil {
			return err
		}
	}
	return nil
}

func execTx(ctx context.Context, db *pgxpool.Pool, iso pgx.TxIsoLevel, fn func(context.Context, pgx.Tx) error) (retErr error) {
	t, err := db.BeginTx(ctx, pgx.TxOptions{IsoLevel: iso})
	if err != nil {
		return fmt.Errorf("begin: %w", err)
	}
	defer func() {
		if retErr != nil {
			_ = t.Rollback(ctx)
		}
	}()
	if err := fn(ctx, t); err != nil {
		return err
	}
	return t.Commit(ctx)
}
