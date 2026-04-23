package nonrepeatable_read_test

import (
	"context"
	"testing"

	"github.com/yutaqqq/pg-serializable-patterns/internal/testdb"
	"github.com/yutaqqq/pg-serializable-patterns/scenarios/nonrepeatable_read"
)

// TestNonRepeatableRead_OccursAtReadCommitted verifies the anomaly is reproducible.
func TestNonRepeatableRead_OccursAtReadCommitted(t *testing.T) {
	ctx := context.Background()
	pool := testdb.Start(ctx, t)

	if err := nonrepeatable_read.Setup(ctx, pool); err != nil {
		t.Fatalf("setup: %v", err)
	}

	result, err := nonrepeatable_read.ReproduceAtReadCommitted(ctx, pool)
	if err != nil {
		t.Fatalf("scenario: %v", err)
	}

	t.Logf("READ COMMITTED: first=%d, second=%d", result.FirstRead, result.SecondRead)

	if result.FirstRead == result.SecondRead {
		t.Error("expected non-repeatable read (values should differ), but both reads returned the same value")
	}
}

// TestNonRepeatableRead_PreventedByRepeatableRead verifies the fix.
func TestNonRepeatableRead_PreventedByRepeatableRead(t *testing.T) {
	ctx := context.Background()
	pool := testdb.Start(ctx, t)

	if err := nonrepeatable_read.Setup(ctx, pool); err != nil {
		t.Fatalf("setup: %v", err)
	}

	result, err := nonrepeatable_read.FixWithRepeatableRead(ctx, pool)
	if err != nil {
		t.Fatalf("scenario: %v", err)
	}

	t.Logf("REPEATABLE READ: first=%d, second=%d", result.FirstRead, result.SecondRead)

	if result.FirstRead != result.SecondRead {
		t.Errorf("non-repeatable read at REPEATABLE READ: first=%d, second=%d", result.FirstRead, result.SecondRead)
	}
}
