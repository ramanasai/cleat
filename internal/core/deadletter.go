package core

import (
	"context"

	"github.com/jackc/pgx/v5"
)

func (c *Client) ensureDeadLetter(ctx context.Context, id int64) error {
	if c.cfg.DeadLetterQueue == "" {
		return nil
	}
	tx, err := c.pool.Begin(ctx)
	if err != nil {
		return err
	}
	defer tx.Rollback(ctx)
	if err := c.deadLetterTx(ctx, tx, id); err != nil {
		return err
	}
	return tx.Commit(ctx)
}

func (c *Client) deadLetterTx(ctx context.Context, tx pgx.Tx, id int64) error {
	dlq := c.cfg.DeadLetterQueue
	if dlq == "" {
		return nil
	}
	var state, queue, kind string
	var parent *int64
	var priority int
	var args []byte
	var tags []string
	var ciphertext, nonce, digest, kemCT, signature []byte
	var kemParam, kemKey, sigParam, sigKey *string
	err := tx.QueryRow(ctx, `
		SELECT state, queue, kind, priority, dead_letter_of, args, tags,
			args_ciphertext, args_nonce, args_digest, kem_param, kem_key_id, kem_ciphertext,
			sig_param, sig_key_id, signature
		FROM cleat_job WHERE id = $1`, id).Scan(
		&state, &queue, &kind, &priority, &parent, &args, &tags,
		&ciphertext, &nonce, &digest, &kemParam, &kemKey, &kemCT,
		&sigParam, &sigKey, &signature)
	if err != nil {
		return err
	}
	if state != StateDiscarded || queue == dlq || parent != nil {
		return nil
	}
	var exists bool
	if err := tx.QueryRow(ctx, `SELECT EXISTS (SELECT 1 FROM cleat_job WHERE dead_letter_of = $1)`, id).Scan(&exists); err != nil {
		return err
	}
	if exists {
		return nil
	}
	now := c.now()
	if args != nil {
		_, err = tx.Exec(ctx, `
			INSERT INTO cleat_job (state, max_attempts, scheduled_at, priority, args, kind, queue, dead_letter_of, tags)
			VALUES ('available', 1, $1, $2, $3::jsonb, $4, $5, $6, $7)`,
			now, priority, string(args), kind, dlq, id, tags)
		return err
	}
	var newID int64
	if err := tx.QueryRow(ctx, `
		INSERT INTO cleat_job (
			state, max_attempts, scheduled_at, priority, kind, queue, dead_letter_of,
			args_ciphertext, args_nonce, args_digest, kem_param, kem_key_id, kem_ciphertext,
			sig_param, sig_key_id, signature, tags
		) VALUES (
			'available', 1, $1, $2, $3, $4, $5,
			$6, $7, $8, $9, $10, $11,
			$12, $13, '\x00', $14
		) RETURNING id`,
		now, priority, kind, dlq, id,
		ciphertext, nonce, digest, kemParam, kemKey, kemCT,
		sigParam, sigKey, tags).Scan(&newID); err != nil {
		return err
	}
	spec := insertSpec{
		kind: kind, queue: dlq, priority: priority, maxAttempts: 1, scheduled: now, digest: digest,
	}
	return c.signRow(ctx, tx, newID, spec, ciphertext)
}
