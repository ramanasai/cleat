package core

import (
	"context"
	"crypto/hmac"
	"crypto/sha256"
	"encoding/binary"
	"errors"
	"fmt"
	"strconv"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"

	"github.com/ramanasai/cleat/internal/canon"
	"github.com/ramanasai/cleat/internal/jobstate"
)

// InsertOpts selects queue, priority, schedule, attempt limit, and uniqueness.
//
// Argument uniqueness and production sealing use canonical JSON. Object keys
// are sorted by Unicode code point at every level. Arrays keep their element
// order. Scalars keep the encoding of the input. Two payloads that differ only
// by object key order are the same arguments.
type InsertOpts struct {
	Queue       string
	Priority    int
	ScheduledAt time.Time
	MaxAttempts int
	Unique      *UniqueOpts
	// Sequence allows only one running job for the key. Others wait in id order.
	Sequence *SequenceOpts
	// BatchID groups jobs. Hold keeps them pending until ReleaseBatch.
	BatchID   string
	Hold      bool
	Ephemeral bool
	// Tags labels the job. At most 16 tags, each 1..127 characters, with no duplicates.
	Tags []string

	workflowID  int64
	taskName    string
	dependsOn   []string
	waitSignal  string
	afterFailed []string
	timeout     time.Duration
}

// UniqueOpts chooses which job properties must not already exist.
// Kind is part of the key unless ExcludeKind is set. With a nil UniqueOpts on
// InsertOpts, inserts are never rejected as duplicates.
type UniqueOpts struct {
	ByArgs      bool
	ByQueue     bool
	ByPeriod    time.Duration
	ExcludeKind bool
	// States replaces the default conflict set. An empty list uses the default:
	// available, completed, pending, running, retryable, and scheduled.
	// A custom list must include pending, scheduled, available, and running.
	States []string
}

// InsertResult is the stored job, or the existing job when uniqueness rejects a duplicate.
type InsertResult struct {
	ID        int64
	Duplicate bool
}

// Insert stores a job in its own transaction.
func (c *Client) Insert(ctx context.Context, kind string, args []byte, opts *InsertOpts) (*InsertResult, error) {
	if c.cfg.Profile == ProfileProduction && (c.currentSigner() == nil || c.currentKEM() == nil) {
		return nil, errors.New("cleat: production profile requires an ML-KEM decapsulation key and an ML-DSA-65 signing key")
	}
	if err := c.publishRules(ctx); err != nil {
		return nil, err
	}
	spec, err := c.prepareInsert(ctx, kind, args, opts)
	if err != nil {
		return nil, err
	}
	if c.cfg.Profile == ProfileDev {
		res, err := c.insertPlain(ctx, c.pool, spec)
		if err != nil {
			return nil, err
		}
		if !res.Duplicate {
			c.poke()
		}
		c.noteInsert(ctx, res)
		return res, nil
	}
	tx, err := c.pool.Begin(ctx)
	if err != nil {
		return nil, err
	}
	defer tx.Rollback(ctx)
	res, err := c.insertSealed(ctx, tx, spec)
	if err != nil {
		return nil, err
	}
	if err := tx.Commit(ctx); err != nil {
		return nil, err
	}
	if !res.Duplicate {
		c.poke()
	}
	c.noteInsert(ctx, res)
	return res, nil
}

// InsertTx stores a job on tx and does not commit or roll it back.
func (c *Client) InsertTx(ctx context.Context, tx pgx.Tx, kind string, args []byte, opts *InsertOpts) (*InsertResult, error) {
	if c.cfg.Profile == ProfileProduction && (c.currentSigner() == nil || c.currentKEM() == nil) {
		return nil, errors.New("cleat: production profile requires an ML-KEM decapsulation key and an ML-DSA-65 signing key")
	}
	if err := c.publishRules(ctx); err != nil {
		return nil, err
	}
	spec, err := c.prepareInsert(ctx, kind, args, opts)
	if err != nil {
		return nil, err
	}
	var res *InsertResult
	if c.cfg.Profile == ProfileDev {
		res, err = c.insertPlain(ctx, tx, spec)
	} else {
		res, err = c.insertSealed(ctx, tx, spec)
	}
	if err != nil {
		return nil, err
	}
	c.noteInsert(ctx, res)
	return res, nil
}

func (spec insertSpec) extras() (seq []byte, batch string, ephemeral bool, partition any, workflow any, task, signal string, deps, failed []string, timeout any, wake bool) {
	deps = spec.dependsOn
	if deps == nil {
		deps = []string{}
	}
	failed = spec.afterFailed
	if failed == nil {
		failed = []string{}
	}
	if spec.timeout > 0 {
		timeout = int64(spec.timeout)
	}
	if spec.workflowID != 0 {
		workflow = spec.workflowID
	}
	if len(spec.partition) > 0 {
		partition = string(spec.partition)
	}
	return spec.sequenceKey, spec.batchID, spec.ephemeral, partition, workflow, spec.taskName, spec.waitSignal, deps, failed, timeout, spec.state == StateAvailable
}

type insertSpec struct {
	kind        string
	queue       string
	priority    int
	maxAttempts int
	scheduled   time.Time
	state       string
	canonical   []byte
	digest      []byte
	fingerprint []byte
	mask        uint8
	maskText    string
	unique      bool
	sequenceKey []byte
	batchID     string
	ephemeral   bool
	partition   []byte
	workflowID  int64
	taskName    string
	dependsOn   []string
	waitSignal  string
	afterFailed []string
	timeout     time.Duration
	tags        []string
}

func (c *Client) prepareInsert(ctx context.Context, kind string, args []byte, opts *InsertOpts) (insertSpec, error) {
	if err := validKind(kind); err != nil {
		return insertSpec{}, err
	}
	if opts == nil {
		opts = &InsertOpts{}
	}
	if opts.Hold && opts.BatchID == "" && opts.workflowID == 0 {
		// Only ReleaseBatch moves a held job, so without a batch it would stay pending forever.
		return insertSpec{}, errors.New("cleat: Hold requires a BatchID")
	}
	queue, err := validQueue(opts.Queue)
	if err != nil {
		return insertSpec{}, err
	}
	priority, err := validPriority(opts.Priority)
	if err != nil {
		return insertSpec{}, err
	}
	maxAttempts, err := validAttempts(opts.MaxAttempts)
	if err != nil {
		return insertSpec{}, err
	}
	canonical, err := canon.JSON(args)
	if err != nil {
		return insertSpec{}, err
	}
	tags, err := validTags(opts.Tags)
	if err != nil {
		return insertSpec{}, err
	}
	scheduled, state := c.insertSchedule(opts)
	sequenceKey, err := sequenceMaterial(kind, canonical, c.cfg.UniquenessKey, opts.Sequence)
	if err != nil {
		return insertSpec{}, err
	}
	partition, err := c.insertPartition(ctx, queue, canonical)
	if err != nil {
		return insertSpec{}, err
	}
	spec := insertSpec{
		kind:        kind,
		queue:       queue,
		priority:    priority,
		maxAttempts: maxAttempts,
		scheduled:   scheduled,
		state:       state,
		canonical:   canonical,
		sequenceKey: sequenceKey,
		batchID:     opts.BatchID,
		ephemeral:   opts.Ephemeral,
		partition:   partition,
		workflowID:  opts.workflowID,
		taskName:    opts.taskName,
		dependsOn:   opts.dependsOn,
		waitSignal:  opts.waitSignal,
		afterFailed: opts.afterFailed,
		timeout:     opts.timeout,
		tags:        tags,
	}
	return c.applyUnique(spec, opts.Unique)
}

const maxTags = 16

func validTags(tags []string) ([]string, error) {
	if len(tags) > maxTags {
		return nil, fmt.Errorf("cleat: at most %d tags", maxTags)
	}
	seen := make(map[string]struct{}, len(tags))
	out := make([]string, 0, len(tags))
	for _, tag := range tags {
		if tag == "" || len(tag) >= 128 {
			return nil, fmt.Errorf("cleat: tag length must be 1..127")
		}
		if _, ok := seen[tag]; ok {
			return nil, fmt.Errorf("cleat: duplicate tag %q", tag)
		}
		seen[tag] = struct{}{}
		out = append(out, tag)
	}
	return out, nil
}

func validKind(kind string) error {
	if kind == "" || len(kind) >= 128 {
		return fmt.Errorf("cleat: kind length must be 1..127")
	}
	if hasControl(kind) {
		return fmt.Errorf("cleat: kind %q contains a control character", kind)
	}
	return nil
}

// hasControl reports a byte below 0x20 or 0x7f. The signed payload separates
// kind and queue with newlines, so neither may contain one: otherwise a database
// writer could move a newline from one field to the other and keep the signature.
func hasControl(s string) bool {
	for i := 0; i < len(s); i++ {
		if s[i] < 0x20 || s[i] == 0x7f {
			return true
		}
	}
	return false
}

func validQueue(queue string) (string, error) {
	if queue == "" {
		queue = DefaultQueue
	}
	if queue == "*" || len(queue) >= 128 || hasControl(queue) {
		return "", fmt.Errorf("cleat: invalid queue %q", queue)
	}
	return queue, nil
}

func validPriority(priority int) (int, error) {
	if priority == 0 {
		priority = 1
	}
	if priority < 1 || priority > 4 {
		return 0, fmt.Errorf("cleat: priority must be 1..4")
	}
	return priority, nil
}

func validAttempts(maxAttempts int) (int, error) {
	if maxAttempts == 0 {
		maxAttempts = DefaultMaxAttempts
	}
	if maxAttempts < 1 || maxAttempts > 32767 {
		return 0, fmt.Errorf("cleat: max attempts out of range")
	}
	return maxAttempts, nil
}

func (c *Client) insertSchedule(opts *InsertOpts) (time.Time, string) {
	scheduled := opts.ScheduledAt
	if scheduled.IsZero() {
		scheduled = c.now()
	}
	scheduled = scheduled.UTC().Truncate(time.Microsecond)
	state := StateAvailable
	if scheduled.After(c.now()) {
		state = StateScheduled
	}
	if opts.Hold || opts.workflowID != 0 {
		state = StatePending
	}
	return scheduled, state
}

func (c *Client) insertPartition(ctx context.Context, queue string, canonical []byte) ([]byte, error) {
	rule, err := c.insertRule(ctx, queue)
	if err != nil {
		return nil, err
	}
	if len(rule.byArgs) == 0 {
		return nil, nil
	}
	return partitionMaterial(canonical, rule.byArgs)
}

func (c *Client) applyUnique(spec insertSpec, opts *UniqueOpts) (insertSpec, error) {
	if opts == nil {
		return spec, nil
	}
	mask, err := jobstate.ParseUnique(opts.States)
	if err != nil {
		return insertSpec{}, err
	}
	digest, fingerprint, err := c.fingerprint(spec.kind, spec.queue, spec.canonical, opts, c.now())
	if err != nil {
		return insertSpec{}, err
	}
	spec.unique = true
	spec.digest = digest
	spec.fingerprint = fingerprint
	spec.mask = mask
	spec.maskText = jobstate.Format(mask)
	return spec, nil
}

func (c *Client) fingerprint(kind, queue string, canonical []byte, opts *UniqueOpts, scheduled time.Time) ([]byte, []byte, error) {
	mac := sha256.New()
	var digest []byte
	if !opts.ExcludeKind {
		mac.Write([]byte("kind\x00"))
		mac.Write([]byte(kind))
		mac.Write([]byte{0})
	}
	if opts.ByArgs {
		if len(c.cfg.UniquenessKey) < 16 {
			return nil, nil, errors.New("cleat: uniqueness by arguments requires a key of at least 16 bytes")
		}
		h := hmac.New(sha256.New, c.cfg.UniquenessKey)
		h.Write(canonical)
		digest = h.Sum(nil)
		mac.Write([]byte("args\x00"))
		mac.Write(digest)
	}
	if opts.ByQueue {
		mac.Write([]byte("queue\x00"))
		mac.Write([]byte(queue))
		mac.Write([]byte{0})
	}
	if opts.ByPeriod > 0 {
		size := opts.ByPeriod.Nanoseconds()
		if size <= 0 {
			return nil, nil, errors.New("cleat: uniqueness period must be positive")
		}
		bucket := scheduled.UnixNano() / size * size
		mac.Write([]byte("period\x00"))
		var buf [8]byte
		binary.BigEndian.PutUint64(buf[:], uint64(bucket))
		mac.Write(buf[:])
	}
	if opts.ExcludeKind && !opts.ByArgs && !opts.ByQueue && opts.ByPeriod == 0 {
		return nil, nil, errors.New("cleat: uniqueness excludes kind but selects no other dimension")
	}
	return digest, mac.Sum(nil), nil
}

func (c *Client) insertPlain(ctx context.Context, q db, spec insertSpec) (*InsertResult, error) {
	spec, err := waitInSequence(ctx, q, spec)
	if err != nil {
		return nil, err
	}
	args := string(spec.canonical)
	seq, batch, ephemeral, partition, workflow, task, signal, deps, failed, timeout, wake := spec.extras()
	if !spec.unique {
		var id int64
		err := q.QueryRow(ctx, `
			WITH inserted AS (
				INSERT INTO cleat_job (
					state, max_attempts, scheduled_at, priority, args, kind, queue,
					sequence_key, batch_id, ephemeral, partition_args, workflow_id, task_name,
					depends_on, wait_signal, after_failed, timeout_ns, tags
				) VALUES (
					$1, $2, $3, $4, $5::jsonb, $6, $7,
					$8, NULLIF($9, ''), $10, $11::jsonb, $12, NULLIF($13, ''),
					$14, NULLIF($15, ''), $16, $17, $20
				)
				RETURNING id
			)
			SELECT inserted.id
			FROM inserted
			LEFT JOIN LATERAL (SELECT pg_notify($19, '') WHERE $18::bool) AS n ON true`,
			spec.state, spec.maxAttempts, spec.scheduled, spec.priority, args, spec.kind, spec.queue,
			seq, batch, ephemeral, partition, workflow, task, deps, signal, failed, timeout, wake, wakeChannel, spec.tags,
		).Scan(&id)
		if err != nil {
			return nil, err
		}
		return &InsertResult{ID: id}, nil
	}
	return c.insertUnique(ctx, q, spec, &args, nil)
}

func (c *Client) insertSealed(ctx context.Context, tx pgx.Tx, spec insertSpec) (*InsertResult, error) {
	spec, err := waitInSequence(ctx, tx, spec)
	if err != nil {
		return nil, err
	}
	key := c.currentKEM()
	if key == nil {
		return nil, errors.New("cleat: production profile requires an ML-KEM decapsulation key and an ML-DSA-65 signing key")
	}
	env, err := sealArgs(key, spec.canonical)
	if err != nil {
		return nil, err
	}
	signer := c.currentSigner()
	if signer == nil {
		return nil, errors.New("cleat: production profile requires an ML-KEM decapsulation key and an ML-DSA-65 signing key")
	}
	sealed := sealedCols{
		env:     env,
		sigHold: []byte{0},
	}
	var res *InsertResult
	if !spec.unique {
		seq, batch, ephemeral, partition, workflow, task, signal, deps, failed, timeout, _ := spec.extras()
		var id int64
		err = tx.QueryRow(ctx, `
			INSERT INTO cleat_job (
				state, max_attempts, scheduled_at, priority, kind, queue,
				args_ciphertext, args_nonce, kem_param, kem_key_id, kem_ciphertext,
				sig_param, sig_key_id, signature,
				sequence_key, batch_id, ephemeral, partition_args, workflow_id, task_name,
				depends_on, wait_signal, after_failed, timeout_ns, tags
			) VALUES (
				$1, $2, $3, $4, $5, $6,
				$7, $8, $9, $10, $11,
				$12, $13, $14,
				$15, NULLIF($16, ''), $17, $18::jsonb, $19, NULLIF($20, ''),
				$21, NULLIF($22, ''), $23, $24, $25
			) RETURNING id`,
			spec.state, spec.maxAttempts, spec.scheduled, spec.priority, spec.kind, spec.queue,
			env.ciphertext, env.nonce, env.param, env.keyID, env.kem,
			ParamMLDSA65, signer.ID, sealed.sigHold,
			seq, batch, ephemeral, partition, workflow, task, deps, signal, failed, timeout, spec.tags,
		).Scan(&id)
		if err != nil {
			return nil, err
		}
		res = &InsertResult{ID: id}
	} else {
		res, err = c.insertUnique(ctx, tx, spec, nil, &sealed)
		if err != nil || res.Duplicate {
			return res, err
		}
	}
	if err := c.signRow(ctx, tx, res.ID, spec, env.ciphertext); err != nil {
		return nil, err
	}
	return res, nil
}

type sealedCols struct {
	env     envelope
	sigHold []byte
}

func (c *Client) insertUnique(ctx context.Context, q db, spec insertSpec, plain *string, sealed *sealedCols) (*InsertResult, error) {
	activeKey := spec.fingerprint
	if !jobstate.Holds(spec.mask, spec.state) {
		activeKey = nil
	}
	var (
		id  int64
		err error
	)
	seq, batch, ephemeral, partition, workflow, task, signal, deps, failed, timeout, wake := spec.extras()
	if sealed == nil {
		err = q.QueryRow(ctx, `
			WITH inserted AS (
				INSERT INTO cleat_job (
					state, max_attempts, scheduled_at, priority, args, kind, queue,
					args_digest, unique_key, unique_fingerprint, unique_states,
					sequence_key, batch_id, ephemeral, partition_args, workflow_id, task_name,
					depends_on, wait_signal, after_failed, timeout_ns, tags
				) VALUES (
					$1, $2, $3, $4, $5::jsonb, $6, $7,
					$8, $9, $10, $11::bit(8),
					$12, NULLIF($13, ''), $14, $15::jsonb, $16, NULLIF($17, ''),
					$18, NULLIF($19, ''), $20, $21, $24
				)
				ON CONFLICT (unique_key) WHERE unique_key IS NOT NULL DO NOTHING
				RETURNING id
			)
			SELECT inserted.id
			FROM inserted
			LEFT JOIN LATERAL (SELECT pg_notify($23, '') WHERE $22::bool) AS n ON true`,
			spec.state, spec.maxAttempts, spec.scheduled, spec.priority, *plain, spec.kind, spec.queue,
			spec.digest, activeKey, spec.fingerprint, spec.maskText,
			seq, batch, ephemeral, partition, workflow, task, deps, signal, failed, timeout, wake, wakeChannel, spec.tags,
		).Scan(&id)
	} else {
		env := sealed.env
		signer := c.currentSigner()
		if signer == nil {
			return nil, errors.New("cleat: production profile requires an ML-KEM decapsulation key and an ML-DSA-65 signing key")
		}
		err = q.QueryRow(ctx, `
			INSERT INTO cleat_job (
				state, max_attempts, scheduled_at, priority, kind, queue,
				args_ciphertext, args_nonce, args_digest, kem_param, kem_key_id, kem_ciphertext,
				sig_param, sig_key_id, signature,
				unique_key, unique_fingerprint, unique_states,
				sequence_key, batch_id, ephemeral, partition_args, workflow_id, task_name,
				depends_on, wait_signal, after_failed, timeout_ns, tags
			) VALUES (
				$1, $2, $3, $4, $5, $6,
				$7, $8, $9, $10, $11, $12,
				$13, $14, $15,
				$16, $17, $18::bit(8),
				$19, NULLIF($20, ''), $21, $22::jsonb, $23, NULLIF($24, ''),
				$25, NULLIF($26, ''), $27, $28, $29
			)
			ON CONFLICT (unique_key) WHERE unique_key IS NOT NULL DO NOTHING
			RETURNING id`,
			spec.state, spec.maxAttempts, spec.scheduled, spec.priority, spec.kind, spec.queue,
			env.ciphertext, env.nonce, spec.digest, env.param, env.keyID, env.kem,
			ParamMLDSA65, signer.ID, sealed.sigHold,
			activeKey, spec.fingerprint, spec.maskText,
			seq, batch, ephemeral, partition, workflow, task, deps, signal, failed, timeout, spec.tags,
		).Scan(&id)
	}
	if err == nil {
		return &InsertResult{ID: id}, nil
	}
	if !errors.Is(err, pgx.ErrNoRows) {
		return nil, err
	}
	var existing int64
	err = q.QueryRow(ctx, `SELECT id FROM cleat_job WHERE unique_key = $1`, spec.fingerprint).Scan(&existing)
	if err != nil {
		return nil, err
	}
	return &InsertResult{ID: existing, Duplicate: true}, nil
}

func (c *Client) signRow(ctx context.Context, tx pgx.Tx, id int64, spec insertSpec, ciphertext []byte) error {
	signer := c.currentSigner()
	if signer == nil {
		return errors.New("cleat: production profile requires an ML-KEM decapsulation key and an ML-DSA-65 signing key")
	}
	payload := signingPayload(signFields{
		id: id, kind: spec.kind, queue: spec.queue,
		priority: spec.priority, maxAttempts: spec.maxAttempts,
		scheduled: spec.scheduled, digest: spec.digest, ciphertext: ciphertext,
	})
	sig, err := signer.sign(payload)
	if err != nil {
		return err
	}
	var got int64
	err = tx.QueryRow(ctx, `
		WITH signed AS (
			UPDATE cleat_job SET signature = $2 WHERE id = $1 RETURNING id
		)
		SELECT signed.id
		FROM signed
		LEFT JOIN LATERAL (SELECT pg_notify($4, '') WHERE $3::bool) AS n ON true`,
		id, sig, spec.state == StateAvailable, wakeChannel).Scan(&got)
	if errors.Is(err, pgx.ErrNoRows) {
		return fmt.Errorf("cleat: job %d disappeared before it was signed", id)
	}
	return err
}

type signFields struct {
	id          int64
	kind        string
	queue       string
	priority    int
	maxAttempts int
	scheduled   time.Time
	digest      []byte
	ciphertext  []byte
}

// signingPayload is the version 2 encoding that new rows are signed with. It
// covers only fields that never change after insert: id, kind, queue,
// priority, max attempts, uniqueness digest, and ciphertext. The schedule is
// left out because retry, snooze, requeue, rescue, and Retry all move it.
// Each field is length-prefixed, so no boundary between fields can shift.
func signingPayload(in signFields) []byte {
	buf := []byte("cleat-job-v2")
	field := func(b []byte) {
		buf = binary.AppendUvarint(buf, uint64(len(b)))
		buf = append(buf, b...)
	}
	field(strconv.AppendInt(nil, in.id, 10))
	field([]byte(in.kind))
	field([]byte(in.queue))
	field(strconv.AppendInt(nil, int64(in.priority), 10))
	field(strconv.AppendInt(nil, int64(in.maxAttempts), 10))
	field(in.digest)
	field(in.ciphertext)
	return buf
}

// signingPayloadV1 is the encoding rows were signed with before version 2. It
// also covered the scheduled time, so a v1 row verifies only while its
// scheduled_at is unchanged. It is kept to verify those rows, never to sign.
func signingPayloadV1(in signFields) []byte {
	buf := fmt.Appendf(nil, "cleat-job-v1\n%d\n%s\n%s\n%d\n%d\n%d\n",
		in.id, in.kind, in.queue, in.priority, in.maxAttempts, in.scheduled.UTC().UnixNano())
	buf = append(buf, in.digest...)
	buf = append(buf, '\n')
	buf = append(buf, in.ciphertext...)
	return buf
}

func isUniqueViolation(err error) bool {
	var pgErr *pgconn.PgError
	return errors.As(err, &pgErr) && pgErr.Code == "23505"
}
