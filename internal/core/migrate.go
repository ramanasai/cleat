package core

import (
	"context"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/ramanasai/cleat/internal/schema"
)

// Migrate applies the schema. Each version commits in its own transaction.
// Running it again is a no-op.
func Migrate(ctx context.Context, pool *pgxpool.Pool) error {
	return schema.Migrate(ctx, pool)
}

// Migrate applies the schema using the client's pool.
func (c *Client) Migrate(ctx context.Context) error {
	return schema.Migrate(ctx, c.pool)
}
