package core

import (
	"bytes"
	"context"
	"crypto/hmac"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"strconv"
	"strings"

	"github.com/jackc/pgx/v5"
)

// SequenceOpts runs at most one job at a time for a key. Waiting jobs stay
// stored and run in insertion order. A different key runs alongside them.
type SequenceOpts struct {
	ByKind bool
	ByArgs []string
}

func sequenceMaterial(kind string, canonical, key []byte, opts *SequenceOpts) ([]byte, error) {
	if opts == nil {
		return nil, nil
	}
	if len(key) < 16 {
		return nil, errors.New("cleat: sequence requires a uniqueness key of at least 16 bytes")
	}
	if !opts.ByKind && len(opts.ByArgs) == 0 {
		return nil, errors.New("cleat: sequence needs a kind or argument keys")
	}
	mac := hmac.New(sha256.New, key)
	if opts.ByKind {
		mac.Write([]byte("kind\x00"))
		mac.Write([]byte(kind))
		mac.Write([]byte{0})
	}
	for _, path := range opts.ByArgs {
		mac.Write([]byte("arg2\x00"))
		mac.Write([]byte(path))
		mac.Write([]byte{0})
		raw, ok := rawJSONAt(canonical, path)
		if ok {
			// The exact JSON text keeps "1" apart from 1, null apart from a
			// missing field, and large integers exact. JSON text has no NUL byte.
			mac.Write([]byte("value\x00"))
			mac.Write(raw)
		} else {
			mac.Write([]byte("missing"))
		}
		mac.Write([]byte{0})
	}
	return mac.Sum(nil), nil
}

// rawJSONAt returns the JSON text at a dotted path of objects, and whether
// the path exists. canonical is the canonical encoding, so equal objects give
// equal text.
func rawJSONAt(canonical []byte, path string) ([]byte, bool) {
	cur := json.RawMessage(canonical)
	for _, part := range strings.Split(path, ".") {
		var obj map[string]json.RawMessage
		if err := json.Unmarshal(cur, &obj); err != nil || obj == nil {
			return nil, false
		}
		next, ok := obj[part]
		if !ok {
			return nil, false
		}
		cur = next
	}
	// canonical has sorted keys at every level, so equal values give equal text.
	return bytes.TrimSpace(cur), true
}

func lookupJSON(raw []byte, path string) string {
	var cur any
	if err := json.Unmarshal(raw, &cur); err != nil {
		return ""
	}
	for _, part := range strings.Split(path, ".") {
		obj, ok := cur.(map[string]any)
		if !ok {
			return ""
		}
		next, ok := obj[part]
		if !ok || next == nil {
			return ""
		}
		cur = next
	}
	switch v := cur.(type) {
	case string:
		return v
	case float64:
		return strconv.FormatFloat(v, 'f', -1, 64)
	case bool:
		return strconv.FormatBool(v)
	default:
		encoded, err := json.Marshal(v)
		if err != nil {
			return ""
		}
		return string(encoded)
	}
}

// openStates are the states in which a job still holds its place in a sequence.
const openStates = `('available', 'scheduled', 'running', 'retryable', 'pending')`

// waitInSequence stores a sequenced job as pending when an earlier job with the
// same key is still open, so claims never have to step over it. A job that
// misses an open predecessor because that row is not yet committed is stored
// as usual; the claim still checks the sequence, so order is kept either way.
func waitInSequence(ctx context.Context, q db, spec insertSpec) (insertSpec, error) {
	if spec.sequenceKey == nil || (spec.state != StateAvailable && spec.state != StateScheduled) {
		return spec, nil
	}
	var open bool
	if err := q.QueryRow(ctx, `
		SELECT EXISTS (SELECT 1 FROM cleat_job WHERE sequence_key = $1 AND state IN `+openStates+`)`,
		spec.sequenceKey).Scan(&open); err != nil {
		return spec, err
	}
	if open {
		spec.state = StatePending
	}
	return spec, nil
}

// releaseSequence runs in the transaction that made job id terminal. If the
// first open job left in its sequence is waiting, it becomes due.
func (c *Client) releaseSequence(ctx context.Context, tx pgx.Tx, id int64) error {
	_, err := tx.Exec(ctx, `
		WITH finished AS (
			SELECT sequence_key FROM cleat_job WHERE id = $1 AND sequence_key IS NOT NULL
		),
		head AS (
			SELECT j.id, j.state, j.batch_id, j.workflow_id
			FROM cleat_job AS j, finished
			WHERE j.sequence_key = finished.sequence_key AND j.state IN `+openStates+`
			ORDER BY j.id
			LIMIT 1
		),
		released AS (
			UPDATE cleat_job AS j
			SET state = CASE WHEN j.scheduled_at <= $2 THEN 'available'::cleat_job_state ELSE 'scheduled'::cleat_job_state END
			FROM head
			WHERE j.id = head.id AND head.state = 'pending' AND head.batch_id IS NULL AND head.workflow_id IS NULL
			RETURNING j.state
		)
		SELECT pg_notify($3, '') FROM released WHERE state = 'available'`,
		id, c.now(), wakeChannel)
	return err
}

// releaseWaitingSequences is the leader's sweep for a waiting job whose
// predecessor finished before the waiting job's insert committed. It releases
// every sequence whose first open job is waiting.
func (c *Client) releaseWaitingSequences(ctx context.Context) error {
	if !c.isLeader() {
		return nil
	}
	var released int
	err := c.pool.QueryRow(ctx, `
		WITH heads AS (
			SELECT DISTINCT ON (sequence_key) id, state, batch_id, workflow_id
			FROM cleat_job
			WHERE sequence_key IS NOT NULL AND state IN `+openStates+`
			ORDER BY sequence_key, id
		),
		released AS (
			UPDATE cleat_job AS j
			SET state = CASE WHEN j.scheduled_at <= $1 THEN 'available'::cleat_job_state ELSE 'scheduled'::cleat_job_state END
			FROM heads
			WHERE j.id = heads.id AND heads.state = 'pending' AND heads.batch_id IS NULL AND heads.workflow_id IS NULL
			RETURNING j.state
		),
		woken AS (
			SELECT pg_notify($2, '') FROM released WHERE state = 'available' LIMIT 1
		)
		SELECT (SELECT count(*) FROM released) + 0 * (SELECT count(*) FROM woken)`,
		c.now(), wakeChannel).Scan(&released)
	if err != nil {
		return err
	}
	if released > 0 {
		c.poke()
	}
	return nil
}
