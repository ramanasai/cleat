// Package run is the shared setup for the example programs.
package run

import (
	"context"
	"errors"
	"os"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/ramanasai/cleat"
)

// Open returns a migrated pool. Set CLEAT_DATABASE_URL to a PostgreSQL DSN.
// The caller closes the pool.
func Open(ctx context.Context) (*pgxpool.Pool, error) {
	dsn := os.Getenv("CLEAT_DATABASE_URL")
	if dsn == "" {
		return nil, errors.New("set CLEAT_DATABASE_URL to a PostgreSQL DSN")
	}
	pool, err := pgxpool.New(ctx, dsn)
	if err != nil {
		return nil, err
	}
	if err := pool.Ping(ctx); err != nil {
		pool.Close()
		return nil, err
	}
	if err := cleat.Migrate(ctx, pool); err != nil {
		pool.Close()
		return nil, err
	}
	return pool, nil
}

// ClearKind removes rows of one kind so a repeated run does not work leftovers.
func ClearKind(ctx context.Context, pool *pgxpool.Pool, kind string) error {
	_, err := pool.Exec(ctx, `DELETE FROM cleat_job WHERE kind = $1`, kind)
	return err
}

// Dev builds a working dev client. Handlers must already be registered.
func Dev(pool *pgxpool.Pool, workers *cleat.Workers, queues map[string]cleat.QueueConfig) (*cleat.Client, error) {
	cfg := cleat.Config{
		Profile:      cleat.ProfileDev,
		Workers:      workers,
		Queues:       queues,
		PollInterval: 20 * time.Millisecond,
	}
	return cleat.New(pool, cfg)
}
