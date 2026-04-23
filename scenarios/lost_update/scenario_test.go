package lost_update_test

import (
	"context"
	"testing"

	"github.com/yutaqqq/pg-serializable-patterns/internal/testdb"
	"github.com/yutaqqq/pg-serializable-patterns/scenarios/lost_update"
)

func TestLostUpdate_OccursWithoutLocking(t *testing.T) {
	ctx := context.Background()
	pool := testdb.Start(ctx, t)

	if err := lost_update.Setup(ctx, pool); err != nil {
		t.Fatalf("setup: %v", err)
	}

	if err := lost_update.ReproduceLostUpdate(ctx, pool); err != nil {
		t.Fatalf("scenario: %v", err)
	}

	bal, err := lost_update.Balance(ctx, pool)
	if err != nil {
		t.Fatalf("read balance: %v", err)
	}

	t.Logf("Without locking: final balance = %d (expected 70 for correct, 80 for lost update anomaly)", bal)

	// Lost update: T2's write was based on the original 100 instead of T1's 90.
	// Result is 80 instead of 70.
	if bal == 70 {
		t.Error("expected lost update (balance=80) but got correct balance=70; race condition may not have triggered")
	}
}

func TestLostUpdate_FixedWithSelectForUpdate(t *testing.T) {
	ctx := context.Background()
	pool := testdb.Start(ctx, t)

	if err := lost_update.Setup(ctx, pool); err != nil {
		t.Fatalf("setup: %v", err)
	}

	if err := lost_update.FixWithSelectForUpdate(ctx, pool); err != nil {
		t.Fatalf("scenario: %v", err)
	}

	bal, err := lost_update.Balance(ctx, pool)
	if err != nil {
		t.Fatalf("read balance: %v", err)
	}

	t.Logf("SELECT FOR UPDATE: final balance = %d", bal)

	if bal != 70 {
		t.Errorf("expected balance=70 (both deductions applied), got %d", bal)
	}
}

func TestLostUpdate_FixedWithAtomicUpdate(t *testing.T) {
	ctx := context.Background()
	pool := testdb.Start(ctx, t)

	if err := lost_update.Setup(ctx, pool); err != nil {
		t.Fatalf("setup: %v", err)
	}

	if err := lost_update.FixWithAtomicUpdate(ctx, pool); err != nil {
		t.Fatalf("scenario: %v", err)
	}

	bal, err := lost_update.Balance(ctx, pool)
	if err != nil {
		t.Fatalf("read balance: %v", err)
	}

	t.Logf("Atomic UPDATE: final balance = %d", bal)

	if bal != 70 {
		t.Errorf("expected balance=70 (both deductions applied), got %d", bal)
	}
}
