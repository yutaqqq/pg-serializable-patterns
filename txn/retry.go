// Package txn provides RetryableTransaction — a helper that executes work
// inside a PostgreSQL transaction and automatically retries on serialization
// failures (SQLSTATE 40001) and deadlocks (40P01) with exponential backoff.
//
// Serialization failures are an expected, normal part of using PostgreSQL
// SERIALIZABLE isolation. Callers MUST be prepared to retry.
//
// ASCII diagram — typical retry flow:
//
//	attempt 1 ──► BEGIN ──► work ──► COMMIT ──► 40001 (serialization failure)
//	                └── ROLLBACK ──┘
//	  backoff: ~10ms
//	attempt 2 ──► BEGIN ──► work ──► COMMIT ──► OK ✓
package txn

import (
	"context"
	"errors"
	"fmt"
	"math/rand/v2"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"
)

const (
	sqlstateSerializationFailure = "40001"
	sqlstateDeadlock             = "40P01"
)

// Func is the work executed inside a retryable transaction.
// If Func returns an error the transaction is rolled back.
// On 40001 / 40P01 the whole transaction is retried from scratch.
type Func func(ctx context.Context, tx pgx.Tx) error

// RetryableTransaction executes fn inside a transaction at iso isolation level.
// On serialization failure or deadlock it retries with exponential backoff
// (base 10 ms, ±100 % jitter) up to maxAttempts times.
func RetryableTransaction(
	ctx context.Context,
	db *pgxpool.Pool,
	iso pgx.TxIsoLevel,
	maxAttempts int,
	fn Func,
) error {
	if maxAttempts <= 0 {
		maxAttempts = 5
	}

	for attempt := 0; attempt < maxAttempts; attempt++ {
		err := execTx(ctx, db, iso, fn)
		if err == nil {
			return nil
		}
		if !isRetryable(err) {
			return err
		}
		if attempt+1 == maxAttempts {
			break
		}

		base := time.Duration(1<<uint(attempt)) * 10 * time.Millisecond
		sleep := base + time.Duration(rand.Int64N(int64(base)))
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(sleep):
		}
	}

	return fmt.Errorf("transaction failed after %d attempts (serialization failure)", maxAttempts)
}

func execTx(ctx context.Context, db *pgxpool.Pool, iso pgx.TxIsoLevel, fn Func) (retErr error) {
	tx, err := db.BeginTx(ctx, pgx.TxOptions{IsoLevel: iso})
	if err != nil {
		return fmt.Errorf("begin: %w", err)
	}
	defer func() {
		if retErr != nil {
			_ = tx.Rollback(ctx)
		}
	}()

	if err := fn(ctx, tx); err != nil {
		return err
	}
	return tx.Commit(ctx)
}

// IsSerializationFailure reports whether err is a PostgreSQL serialization failure.
func IsSerializationFailure(err error) bool {
	var pgErr *pgconn.PgError
	return errors.As(err, &pgErr) && pgErr.Code == sqlstateSerializationFailure
}

func isRetryable(err error) bool {
	var pgErr *pgconn.PgError
	if errors.As(err, &pgErr) {
		return pgErr.Code == sqlstateSerializationFailure || pgErr.Code == sqlstateDeadlock
	}
	return false
}
