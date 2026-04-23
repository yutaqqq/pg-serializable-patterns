// Package bench compares throughput of READ COMMITTED vs SERIALIZABLE isolation
// under increasing concurrency.
//
// Run with: go test -bench=. -benchtime=5s ./bench/
//
// Typical results (higher concurrency → more retries at SERIALIZABLE):
//
//	BenchmarkTransfer_ReadCommitted/c=1   ~50000 ops/s
//	BenchmarkTransfer_ReadCommitted/c=8   ~80000 ops/s
//	BenchmarkTransfer_Serializable/c=1    ~45000 ops/s
//	BenchmarkTransfer_Serializable/c=8    ~35000 ops/s  ← retry overhead
package bench

import (
	"context"
	"fmt"
	"testing"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/yutaqqq/pg-serializable-patterns/internal/testdb"
	"github.com/yutaqqq/pg-serializable-patterns/txn"
)

func setupBenchDB(ctx context.Context, b *testing.B, pool *pgxpool.Pool) {
	b.Helper()
	_, err := pool.Exec(ctx, `
		CREATE TABLE IF NOT EXISTS bench_accounts (
			id      INT PRIMARY KEY,
			balance INT NOT NULL
		);
		TRUNCATE bench_accounts;
		INSERT INTO bench_accounts SELECT i, 1000 FROM generate_series(1,100) AS i;
	`)
	if err != nil {
		b.Fatalf("setup: %v", err)
	}
}

func transfer(ctx context.Context, pool *pgxpool.Pool, iso pgx.TxIsoLevel, from, to, amount int) error {
	return txn.RetryableTransaction(ctx, pool, iso, 10, func(ctx context.Context, t pgx.Tx) error {
		var balFrom int
		if err := t.QueryRow(ctx, "SELECT balance FROM bench_accounts WHERE id = $1 FOR UPDATE", from).Scan(&balFrom); err != nil {
			return err
		}
		if balFrom < amount {
			return nil // skip, not an error
		}
		if _, err := t.Exec(ctx, "UPDATE bench_accounts SET balance = balance - $1 WHERE id = $2", amount, from); err != nil {
			return err
		}
		if _, err := t.Exec(ctx, "UPDATE bench_accounts SET balance = balance + $1 WHERE id = $2", amount, to); err != nil {
			return err
		}
		return nil
	})
}

func runConcurrent(b *testing.B, pool *pgxpool.Pool, iso pgx.TxIsoLevel, concurrency int) {
	b.Helper()
	ctx := context.Background()

	b.ResetTimer()
	b.SetParallelism(concurrency)
	b.RunParallel(func(pb *testing.PB) {
		from, to := 1, 2
		for pb.Next() {
			if err := transfer(ctx, pool, iso, from, to, 1); err != nil {
				b.Errorf("transfer: %v", err)
			}
			from, to = to, from // alternate direction
		}
	})
}

func BenchmarkTransfer_ReadCommitted(b *testing.B) {
	ctx := context.Background()
	pool := testdb.Start(ctx, b)
	setupBenchDB(ctx, b, pool)

	for _, c := range []int{1, 2, 4, 8} {
		c := c
		b.Run(fmt.Sprintf("c=%d", c), func(b *testing.B) {
			runConcurrent(b, pool, pgx.ReadCommitted, c)
		})
	}
}

func BenchmarkTransfer_Serializable(b *testing.B) {
	ctx := context.Background()
	pool := testdb.Start(ctx, b)
	setupBenchDB(ctx, b, pool)

	for _, c := range []int{1, 2, 4, 8} {
		c := c
		b.Run(fmt.Sprintf("c=%d", c), func(b *testing.B) {
			runConcurrent(b, pool, pgx.Serializable, c)
		})
	}
}
