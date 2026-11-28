package core

import (
	"context"
	"errors"

	"github.com/jackc/pgx/v5"
)

// BatchItem is one job in an InsertMany call.
type BatchItem struct {
	Kind string
	Args []byte
	Opts *InsertOpts
}

// InsertMany stores every item in one transaction.
func (c *Client) InsertMany(ctx context.Context, items []BatchItem) ([]*InsertResult, error) {
	tx, err := c.pool.Begin(ctx)
	if err != nil {
		return nil, err
	}
	defer tx.Rollback(ctx)
	out, err := c.InsertManyTx(ctx, tx, items)
	if err != nil {
		return nil, err
	}
	if err := tx.Commit(ctx); err != nil {
		return nil, err
	}
	return out, nil
}

// InsertManyTx stores every item on tx and does not commit it.
func (c *Client) InsertManyTx(ctx context.Context, tx pgx.Tx, items []BatchItem) ([]*InsertResult, error) {
	if len(items) == 0 {
		return nil, errors.New("cleat: empty batch")
	}
	out := make([]*InsertResult, len(items))
	for i, item := range items {
		res, err := c.InsertTx(ctx, tx, item.Kind, item.Args, item.Opts)
		if err != nil {
			return nil, err
		}
		out[i] = res
	}
	return out, nil
}

// ReleaseBatch makes held jobs in the batch eligible. Due jobs become
// available and future jobs become scheduled.
func (c *Client) ReleaseBatch(ctx context.Context, batchID string) error {
	if batchID == "" {
		return errors.New("cleat: batch id is required")
	}
	tx, err := c.pool.Begin(ctx)
	if err != nil {
		return err
	}
	defer tx.Rollback(ctx)
	now := c.now()
	tag, err := tx.Exec(ctx, `
		UPDATE cleat_job
		SET state = CASE WHEN scheduled_at <= $2 THEN 'available'::cleat_job_state ELSE 'scheduled'::cleat_job_state END
		WHERE batch_id = $1 AND state = 'pending'`,
		batchID, now)
	if err != nil {
		return err
	}
	if tag.RowsAffected() == 0 {
		return tx.Commit(ctx)
	}
	if err := c.notifyWake(ctx, tx); err != nil {
		return err
	}
	if err := tx.Commit(ctx); err != nil {
		return err
	}
	c.poke()
	return nil
}
