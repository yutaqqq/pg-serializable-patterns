package dirty_read_test

import (
	"context"
	"testing"

	"github.com/yutaqqq/pg-serializable-patterns/internal/testdb"
	"github.com/yutaqqq/pg-serializable-patterns/scenarios/dirty_read"
)

// TestDirtyRead_PostgresProtects verifies that PostgreSQL never exposes
// uncommitted data, even at READ UNCOMMITTED isolation level.
func TestDirtyRead_PostgresProtects(t *testing.T) {
	ctx := context.Background()
	pool := testdb.Start(ctx, t)

	if err := dirty_read.Setup(ctx, pool); err != nil {
		t.Fatalf("setup: %v", err)
	}

	result, err := dirty_read.AttemptDirtyRead(ctx, pool)
	if err != nil {
		t.Fatalf("scenario: %v", err)
	}

	// PostgreSQL MUST return the committed value (100), not the dirty write (0).
	if result.BalanceSeenByT2 != 100 {
		t.Errorf("dirty read occurred! T2 saw %d, expected 100 (the committed value)", result.BalanceSeenByT2)
	}

	t.Logf("T2 observed balance = %d (committed value, no dirty read)", result.BalanceSeenByT2)
}
