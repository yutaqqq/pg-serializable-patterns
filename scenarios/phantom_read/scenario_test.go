package phantom_read_test

import (
	"context"
	"testing"

	"github.com/yutaqqq/pg-serializable-patterns/internal/testdb"
	"github.com/yutaqqq/pg-serializable-patterns/scenarios/phantom_read"
)

func TestPhantomRead_OccursAtReadCommitted(t *testing.T) {
	ctx := context.Background()
	pool := testdb.Start(ctx, t)

	if err := phantom_read.Setup(ctx, pool); err != nil {
		t.Fatalf("setup: %v", err)
	}

	result, err := phantom_read.ReproduceAtReadCommitted(ctx, pool)
	if err != nil {
		t.Fatalf("scenario: %v", err)
	}

	t.Logf("READ COMMITTED: first count=%d, second count=%d", result.FirstCount, result.SecondCount)

	if result.FirstCount == result.SecondCount {
		t.Error("expected phantom read (counts should differ), but both reads returned the same count")
	}
}

func TestPhantomRead_PreventedBySerializable(t *testing.T) {
	ctx := context.Background()
	pool := testdb.Start(ctx, t)

	if err := phantom_read.Setup(ctx, pool); err != nil {
		t.Fatalf("setup: %v", err)
	}

	result, err := phantom_read.FixWithSerializable(ctx, pool)
	if err != nil {
		t.Fatalf("scenario: %v", err)
	}

	t.Logf("SERIALIZABLE: first count=%d, second count=%d", result.FirstCount, result.SecondCount)

	if result.FirstCount != result.SecondCount {
		t.Errorf("phantom read at SERIALIZABLE: first=%d, second=%d", result.FirstCount, result.SecondCount)
	}
}
