package txn_test

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"

	"github.com/yutaqqq/pg-serializable-patterns/internal/testdb"
	"github.com/yutaqqq/pg-serializable-patterns/txn"
)

func TestRetryableTransaction_Success(t *testing.T) {
	ctx := context.Background()
	pool := testdb.Start(ctx, t)

	calls := 0
	err := txn.RetryableTransaction(ctx, pool, pgx.Serializable, 3, func(ctx context.Context, tx pgx.Tx) error {
		calls++
		_, err := tx.Exec(ctx, "SELECT 1")
		return err
	})
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if calls != 1 {
		t.Errorf("expected 1 call, got %d", calls)
	}
}

func TestRetryableTransaction_RetriesOnSerializationFailure(t *testing.T) {
	ctx := context.Background()
	pool := testdb.Start(ctx, t)

	calls := 0
	err := txn.RetryableTransaction(ctx, pool, pgx.Serializable, 3, func(_ context.Context, _ pgx.Tx) error {
		calls++
		if calls < 3 {
			return &pgconn.PgError{Code: "40001", Message: "could not serialize"}
		}
		return nil
	})
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if calls != 3 {
		t.Errorf("expected 3 calls, got %d", calls)
	}
}

func TestRetryableTransaction_ExhaustsRetries(t *testing.T) {
	ctx := context.Background()
	pool := testdb.Start(ctx, t)

	calls := 0
	err := txn.RetryableTransaction(ctx, pool, pgx.Serializable, 3, func(_ context.Context, _ pgx.Tx) error {
		calls++
		return &pgconn.PgError{Code: "40001", Message: "could not serialize"}
	})
	if err == nil {
		t.Fatal("expected error after exhausted retries")
	}
	if calls != 3 {
		t.Errorf("expected 3 calls, got %d", calls)
	}
}

func TestRetryableTransaction_NonRetryableErrorPassedThrough(t *testing.T) {
	ctx := context.Background()
	pool := testdb.Start(ctx, t)

	sentinel := errors.New("business logic error")
	err := txn.RetryableTransaction(ctx, pool, pgx.Serializable, 3, func(_ context.Context, _ pgx.Tx) error {
		return sentinel
	})
	if !errors.Is(err, sentinel) {
		t.Errorf("expected sentinel error, got %v", err)
	}
}

func TestRetryableTransaction_ContextCancellation(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 50*time.Millisecond)
	defer cancel()
	pool := testdb.Start(context.Background(), t)

	calls := 0
	_ = txn.RetryableTransaction(ctx, pool, pgx.Serializable, 10, func(_ context.Context, _ pgx.Tx) error {
		calls++
		return &pgconn.PgError{Code: "40001", Message: "could not serialize"}
	})
	if calls > 3 {
		t.Errorf("too many retries despite context deadline: %d", calls)
	}
}

func TestIsSerializationFailure(t *testing.T) {
	pgErr := &pgconn.PgError{Code: "40001"}
	if !txn.IsSerializationFailure(pgErr) {
		t.Error("expected true for 40001")
	}
	if txn.IsSerializationFailure(errors.New("other")) {
		t.Error("expected false for non-pg error")
	}
}
