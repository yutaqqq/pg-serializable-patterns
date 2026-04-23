// Package write_skew demonstrates the write skew anomaly — the most subtle
// concurrency bug allowed by REPEATABLE READ.
//
// Write skew occurs when two transactions each read a set of rows, make a
// decision based on what they read, and then write to different rows. Neither
// write individually violates a constraint, but together they do.
//
// Scenario: on-call doctors. Rule: at least one doctor must be on call.
//
// ASCII diagram:
//
//	T1 (REPEATABLE READ)                     T2 (REPEATABLE READ)
//	BEGIN                                    BEGIN
//	SELECT COUNT(*) on_call → 2              SELECT COUNT(*) on_call → 2
//	  "ok, I can go off-call"                  "ok, I can go off-call"
//	UPDATE doctor1 SET on_call=false
//	COMMIT                                   UPDATE doctor2 SET on_call=false
//	                                         COMMIT
//
//	Result: 0 doctors on call — constraint violated! (write skew)
//
// Fix: use SERIALIZABLE — one transaction gets SQLSTATE 40001 and must retry.
// After retry, it sees only 1 doctor on call and decides not to go off-call.
package write_skew

import (
	"context"
	"fmt"
	"sync"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/yutaqqq/pg-serializable-patterns/txn"
)

// Setup creates the doctors table with two on-call doctors.
func Setup(ctx context.Context, db *pgxpool.Pool) error {
	_, err := db.Exec(ctx, `
		CREATE TABLE IF NOT EXISTS doctors (
			id      SERIAL PRIMARY KEY,
			name    TEXT NOT NULL,
			on_call BOOLEAN NOT NULL DEFAULT true
		);
		TRUNCATE doctors RESTART IDENTITY;
		INSERT INTO doctors (name, on_call) VALUES ('Alice', true), ('Bob', true);
	`)
	return err
}

// OnCallCount returns the number of doctors currently on call.
func OnCallCount(ctx context.Context, db *pgxpool.Pool) (int, error) {
	var n int
	err := db.QueryRow(ctx, "SELECT COUNT(*) FROM doctors WHERE on_call = true").Scan(&n)
	return n, err
}

// WriteSkewResult reports what happened when both doctors tried to go off-call.
type WriteSkewResult struct {
	// FinalOnCall is the number of doctors on call after both transactions commit.
	FinalOnCall int
	// T1Err is the error from transaction 1, if any.
	T1Err error
	// T2Err is the error from transaction 2, if any.
	T2Err error
}

// ReproduceAtRepeatableRead runs two concurrent goroutines that both try to
// go off-call at REPEATABLE READ isolation. Both should succeed — leaving zero
// doctors on call (the anomaly).
func ReproduceAtRepeatableRead(ctx context.Context, db *pgxpool.Pool) (WriteSkewResult, error) {
	// Synchronisation barriers so the transactions overlap in time.
	// Phase 1: both transactions must read before either writes.
	var (
		t1Read = make(chan struct{})
		t2Read = make(chan struct{})
	)

	var (
		mu  sync.Mutex
		res WriteSkewResult
	)

	run := func(doctorID int, myRead, otherRead chan struct{}) {
		err := execTx(ctx, db, pgx.RepeatableRead, func(ctx context.Context, t pgx.Tx) error {
			var count int
			if err := t.QueryRow(ctx, "SELECT COUNT(*) FROM doctors WHERE on_call = true").Scan(&count); err != nil {
				return err
			}

			close(myRead) // signal: I have read
			<-otherRead   // wait: other has read

			if count > 1 {
				if _, err := t.Exec(ctx, "UPDATE doctors SET on_call = false WHERE id = $1", doctorID); err != nil {
					return err
				}
			}
			return nil
		})

		mu.Lock()
		if doctorID == 1 {
			res.T1Err = err
		} else {
			res.T2Err = err
		}
		mu.Unlock()
	}

	var wg sync.WaitGroup
	wg.Add(2)
	go func() { defer wg.Done(); run(1, t1Read, t2Read) }()
	go func() { defer wg.Done(); run(2, t2Read, t1Read) }()
	wg.Wait()

	n, err := OnCallCount(ctx, db)
	if err != nil {
		return WriteSkewResult{}, fmt.Errorf("final count: %w", err)
	}
	res.FinalOnCall = n
	return res, nil
}

// FixWithSerializable runs the same scenario at SERIALIZABLE isolation.
// One transaction will get a 40001 and be automatically retried.
// After retry it will see only 1 doctor on call and refuse to go off-call.
func FixWithSerializable(ctx context.Context, db *pgxpool.Pool) (WriteSkewResult, error) {
	var (
		mu  sync.Mutex
		res WriteSkewResult
	)

	runSerialized := func(doctorID int) {
		err := txn.RetryableTransaction(ctx, db, pgx.Serializable, 5,
			func(ctx context.Context, t pgx.Tx) error {
				var count int
				if err := t.QueryRow(ctx, "SELECT COUNT(*) FROM doctors WHERE on_call = true").Scan(&count); err != nil {
					return err
				}
				if count > 1 {
					if _, err := t.Exec(ctx, "UPDATE doctors SET on_call = false WHERE id = $1", doctorID); err != nil {
						return err
					}
				}
				return nil
			})

		mu.Lock()
		if doctorID == 1 {
			res.T1Err = err
		} else {
			res.T2Err = err
		}
		mu.Unlock()
	}

	var wg sync.WaitGroup
	wg.Add(2)
	go func() { defer wg.Done(); runSerialized(1) }()
	go func() { defer wg.Done(); runSerialized(2) }()
	wg.Wait()

	n, err := OnCallCount(ctx, db)
	if err != nil {
		return WriteSkewResult{}, fmt.Errorf("final count: %w", err)
	}
	res.FinalOnCall = n
	return res, nil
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
