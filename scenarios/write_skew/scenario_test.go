package write_skew_test

import (
	"context"
	"testing"

	"github.com/yutaqqq/pg-serializable-patterns/internal/testdb"
	"github.com/yutaqqq/pg-serializable-patterns/scenarios/write_skew"
)

// TestWriteSkew_OccursAtRepeatableRead verifies that two concurrent transactions
// at REPEATABLE READ can both go off-call, violating the "at least 1 on-call" rule.
func TestWriteSkew_OccursAtRepeatableRead(t *testing.T) {
	ctx := context.Background()
	pool := testdb.Start(ctx, t)

	if err := write_skew.Setup(ctx, pool); err != nil {
		t.Fatalf("setup: %v", err)
	}

	result, err := write_skew.ReproduceAtRepeatableRead(ctx, pool)
	if err != nil {
		t.Fatalf("scenario: %v", err)
	}

	t.Logf("REPEATABLE READ: T1err=%v T2err=%v finalOnCall=%d",
		result.T1Err, result.T2Err, result.FinalOnCall)

	// Both transactions should have committed successfully (write skew = both commit).
	if result.T1Err != nil || result.T2Err != nil {
		t.Errorf("expected both transactions to commit, got T1=%v T2=%v", result.T1Err, result.T2Err)
	}
	// The anomaly: zero doctors on call.
	if result.FinalOnCall != 0 {
		t.Errorf("expected write skew to leave 0 doctors on call, got %d", result.FinalOnCall)
	}
}

// TestWriteSkew_PreventedBySerializable verifies SERIALIZABLE prevents the anomaly.
func TestWriteSkew_PreventedBySerializable(t *testing.T) {
	ctx := context.Background()
	pool := testdb.Start(ctx, t)

	if err := write_skew.Setup(ctx, pool); err != nil {
		t.Fatalf("setup: %v", err)
	}

	result, err := write_skew.FixWithSerializable(ctx, pool)
	if err != nil {
		t.Fatalf("scenario: %v", err)
	}

	t.Logf("SERIALIZABLE: T1err=%v T2err=%v finalOnCall=%d",
		result.T1Err, result.T2Err, result.FinalOnCall)

	if result.T1Err != nil {
		t.Errorf("T1 error: %v", result.T1Err)
	}
	if result.T2Err != nil {
		t.Errorf("T2 error: %v", result.T2Err)
	}

	// At least one doctor must remain on call.
	if result.FinalOnCall < 1 {
		t.Errorf("SERIALIZABLE allowed write skew: %d doctors on call", result.FinalOnCall)
	}
}
