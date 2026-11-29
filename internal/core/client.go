package core

import (
	"bytes"
	"context"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"sync"
	"sync/atomic"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/ramanasai/cleat/internal/jobstate"
)

const (
	// StateAvailable is ready to run.
	StateAvailable = jobstate.Available
	// StateScheduled waits for its scheduled time.
	StateScheduled = jobstate.Scheduled
	// StateRunning is locked by a worker.
	StateRunning = jobstate.Running
	// StateRetryable waits for a retry.
	StateRetryable = jobstate.Retryable
	// StateCompleted finished successfully.
	StateCompleted = jobstate.Completed
	// StateCancelled was cancelled.
	StateCancelled = jobstate.Cancelled
	// StateDiscarded will not be retried.
	StateDiscarded = jobstate.Discarded
	// StatePending is staged and is not fetched or deleted by retention.
	StatePending = jobstate.Pending

	// DefaultQueue is the queue used when an insert does not name one.
	DefaultQueue = "default"

	// DefaultMaxAttempts includes the first run.
	DefaultMaxAttempts = 25

	defaultPoll             = 100 * time.Millisecond
	defaultSoftStop         = 10 * time.Second
	defaultRescueAfter      = 5 * time.Minute
	defaultLeaseFor         = 10 * time.Second
	defaultCompletedKeep    = 24 * time.Hour
	defaultCancelledKeep    = 7 * 24 * time.Hour
	defaultDiscardedKeep    = 7 * 24 * time.Hour
	verificationFailureText = "verification failed"
	uniqueRetryConflictText = "uniqueness conflict on retry"
)

// errVerify marks a signature or envelope failure. A discarded job with this
// error is not copied onto the dead-letter queue.
var errVerify = errors.New(verificationFailureText)

type verifyError struct {
	err error
}

func (e verifyError) Error() string {
	if e.err == nil || e.err.Error() == verificationFailureText {
		return verificationFailureText
	}
	return verificationFailureText + ": " + e.err.Error()
}

func (e verifyError) Unwrap() error { return errVerify }

func failedVerify(err error) error { return verifyError{err: err} }

// Profile selects how job arguments are stored.
type Profile int

const (
	// ProfileProduction encrypts arguments and signs each job. It is the zero value.
	ProfileProduction Profile = iota
	// ProfileDev stores plaintext arguments and must be selected explicitly.
	ProfileDev
)

// QueueConfig limits how many jobs one client runs for a queue.
// Retention fields replace the client-wide horizons for this queue when set.
type QueueConfig struct {
	MaxWorkers         int
	Concurrency        *Concurrency
	CompletedRetention time.Duration
	CancelledRetention time.Duration
	DiscardedRetention time.Duration
	// RescueAfter replaces Config.RescueAfter for running jobs on this queue.
	// It is stored on the queue when the client starts, so the leader applies
	// it even when the leader does not work this queue. Zero leaves any stored
	// value in place; SetRescueAfter changes or clears it.
	RescueAfter time.Duration
	// Tags limits fetch to jobs that share at least one tag.
	// Empty fetches every job on the queue, including jobs with no tags.
	Tags []string
}

// Config configures a client. The zero Profile is production.
type Config struct {
	Profile            Profile
	InsertOnly         bool
	Queues             map[string]QueueConfig
	Workers            *Workers
	PollInterval       time.Duration
	SoftStopTimeout    time.Duration
	RescueAfter        time.Duration
	LeaseFor           time.Duration
	LeaseName          string
	CompletedRetention time.Duration
	CancelledRetention time.Duration
	DiscardedRetention time.Duration
	DeadLetterQueue    string
	Periodic           []Periodic
	UniquenessKey      []byte
	KEMKeys            []*KEMKey
	CurrentKEM         string
	// Signer signs new jobs when CurrentSigner is empty. Signers lists every
	// key that may verify a stored job, including Signer.
	Signer        *Signer
	Signers       []*Signer
	CurrentSigner string
	Rand          io.Reader
	// Now replaces the clock, for tests. When it is nil the leader lease is
	// timed by the database clock, so clients on machines with skewed clocks
	// still agree on when a lease expires.
	Now func() time.Time
	// dbClock is true when Now was not set.
	dbClock bool
	// RetryDelay replaces the default attempt^4 wait. Nil keeps that wait.
	RetryDelay RetryDelay
	// Hooks observes inserts, handler errors, and successful completions.
	Hooks *Hooks
}

// RetryDelay chooses the wait after a failed attempt. attempt is the attempt
// that just failed, starting at 1. A negative duration waits zero.
type RetryDelay func(attempt int, err error) time.Duration

// Hooks observes queue activity. Each hook runs after the database write that
// it reports. A panic inside a hook is ignored. Insert on InsertTx runs when
// the row is written to the caller's transaction, before that transaction commits.
type Hooks struct {
	Insert   func(context.Context, *InsertResult)
	Error    func(context.Context, *Job, error)
	Complete func(context.Context, *Job)
}

// Handler runs one job. Args are plaintext for the dev profile and decrypted
// for the production profile.
type Handler func(context.Context, *Job) error

// Job is the view of a row passed to a handler.
// Set Output before returning nil to store a result other tasks can read.
// Checkpoint is progress saved by SaveCheckpoint on an earlier attempt.
// Inputs holds the output of completed workflow dependencies, keyed by task name.
type Job struct {
	ID           int64
	Kind         string
	Args         []byte
	Queue        string
	Priority     int
	Attempt      int
	MaxAttempts  int
	ScheduledAt  time.Time
	Output       []byte
	Inputs       map[string][]byte
	Checkpoint   []byte
	Tags         []string
	WorkflowID   int64
	TaskName     string
	fingerprint  []byte
	uniqueStates uint8
}

// Workers registers handlers before they are copied into a client.
type Workers struct {
	mu sync.Mutex
	m  map[string]registered
}

type registered struct {
	work     Handler
	complete func(context.Context, pgx.Tx, *Job) error
}

// NewWorkers returns an empty registry.
func NewWorkers() *Workers {
	return &Workers{m: map[string]registered{}}
}

// Add registers a handler. kind must be unique within the registry.
func (w *Workers) Add(kind string, fn Handler) error {
	return w.AddComplete(kind, fn, nil)
}

// AddComplete registers a handler and an optional callback that runs in the
// same transaction that marks the job completed.
func (w *Workers) AddComplete(kind string, fn Handler, complete func(context.Context, pgx.Tx, *Job) error) error {
	if kind == "" || len(kind) >= 128 {
		return fmt.Errorf("cleat: kind length must be 1..127")
	}
	if fn == nil {
		return fmt.Errorf("cleat: nil handler for %q", kind)
	}
	w.mu.Lock()
	defer w.mu.Unlock()
	if _, ok := w.m[kind]; ok {
		return fmt.Errorf("cleat: duplicate handler %q", kind)
	}
	w.m[kind] = registered{work: fn, complete: complete}
	return nil
}

// HandleJSON registers a handler that receives args decoded into T.
// T is any JSON value the encoding/json package can store. Invalid args are
// returned to the client and follow the normal retry rule.
func HandleJSON[T any](w *Workers, kind string, fn func(context.Context, *Job, T) error) error {
	if fn == nil {
		return fmt.Errorf("cleat: nil handler for %q", kind)
	}
	return w.Add(kind, func(ctx context.Context, job *Job) error {
		var value T
		raw := bytes.TrimSpace(job.Args)
		if len(raw) == 0 {
			raw = []byte("{}")
		}
		if err := json.Unmarshal(raw, &value); err != nil {
			return fmt.Errorf("cleat: job arguments: %w", err)
		}
		return fn(ctx, job, value)
	})
}

// Client inserts jobs and, unless it is insert-only, works them.
type Client struct {
	pool *pgxpool.Pool
	cfg  Config
	id   string

	workers  map[string]registered
	kem      map[string]*KEMKey
	signers  map[string]*Signer
	periodic []parsedPeriodic
	inflight map[string]int
	conc     map[string]Concurrency
	// ruleCache holds the stored concurrency rule an insert last read, per queue.
	ruleCache map[string]cachedRule
	// rulesPublished is set once this client's QueueConfig rules are stored.
	rulesPublished atomic.Bool

	mu           sync.Mutex
	leader       bool
	signerID     string
	lastPeriodic []time.Time
	ranStart     []bool
	lastElect    time.Time
	leaseUntil   time.Time
	lastHeavy    time.Time

	lifeMu sync.Mutex
	life   int
	ep     *epoch
	sem    map[string]chan struct{}

	kicks     []chan struct{}
	listening atomic.Bool
}

const (
	lifeIdle int = iota
	lifeRunning
	lifeStopping
)

// epoch is one Start/Stop generation. Its wait groups are not reused, so a
// Stop that is still waiting cannot observe the next Start.
type epoch struct {
	runCtx     context.Context
	workCtx    context.Context
	runCancel  context.CancelFunc
	workCancel context.CancelFunc
	producerWG sync.WaitGroup
	workerWG   sync.WaitGroup
}

// New builds a client. The pool is not closed by the client.
// The production profile fails when the ML-KEM or ML-DSA-65 key is missing,
// so a client that cannot start also cannot insert.
func New(pool *pgxpool.Pool, cfg Config) (*Client, error) {
	if pool == nil {
		return nil, errors.New("cleat: nil pool")
	}
	cfg, err := prepareConfig(cfg)
	if err != nil {
		return nil, err
	}
	kem, err := collectKEM(cfg.KEMKeys)
	if err != nil {
		return nil, err
	}
	signers, signerID, err := collectSigners(cfg)
	if err != nil {
		return nil, err
	}
	if err := requireProductionKeys(cfg, kem, signers, signerID); err != nil {
		return nil, err
	}
	workers := copyWorkers(cfg.Workers)
	schedules := append([]Periodic(nil), cfg.Periodic...)
	parsed, err := parsePeriodic(schedules)
	if err != nil {
		return nil, err
	}
	cfg.Periodic = nil
	id, err := newClientID()
	if err != nil {
		return nil, err
	}
	return &Client{
		pool:         pool,
		cfg:          cfg,
		id:           id,
		workers:      workers,
		kem:          kem,
		signers:      signers,
		signerID:     signerID,
		periodic:     parsed,
		lastPeriodic: make([]time.Time, len(parsed)),
		ranStart:     make([]bool, len(parsed)),
		inflight:     map[string]int{},
		conc:         copyConcurrency(cfg.Queues),
		sem:          workerSlots(cfg.Queues),
	}, nil
}

func prepareConfig(cfg Config) (Config, error) {
	if err := knownProfile(cfg.Profile); err != nil {
		return Config{}, err
	}
	cfg.PollInterval = orDuration(cfg.PollInterval, defaultPoll)
	cfg.SoftStopTimeout = orDuration(cfg.SoftStopTimeout, defaultSoftStop)
	cfg.RescueAfter = orDuration(cfg.RescueAfter, defaultRescueAfter)
	cfg.LeaseFor = orDuration(cfg.LeaseFor, defaultLeaseFor)
	cfg.CompletedRetention = orDuration(cfg.CompletedRetention, defaultCompletedKeep)
	cfg.CancelledRetention = orDuration(cfg.CancelledRetention, defaultCancelledKeep)
	cfg.DiscardedRetention = orDuration(cfg.DiscardedRetention, defaultDiscardedKeep)
	if cfg.LeaseName == "" {
		cfg.LeaseName = DefaultQueue
	}
	if cfg.Rand == nil {
		cfg.Rand = rand.Reader
	}
	if cfg.Now == nil {
		cfg.Now = time.Now
		cfg.dbClock = true
	}
	if !cfg.InsertOnly && len(cfg.Queues) == 0 {
		cfg.Queues = map[string]QueueConfig{DefaultQueue: {MaxWorkers: 100}}
	}
	if err := checkQueues(cfg.Queues); err != nil {
		return Config{}, err
	}
	return cfg, nil
}

func knownProfile(profile Profile) error {
	switch profile {
	case ProfileProduction, ProfileDev:
		return nil
	default:
		return errors.New("cleat: unknown profile")
	}
}

func orDuration(value, fallback time.Duration) time.Duration {
	if value <= 0 {
		return fallback
	}
	return value
}

func checkQueues(queues map[string]QueueConfig) error {
	for name, q := range queues {
		if err := checkQueue(name, q); err != nil {
			return err
		}
	}
	return nil
}

func checkQueue(name string, q QueueConfig) error {
	if name == "" || name == "*" || len(name) >= 128 {
		return fmt.Errorf("cleat: invalid queue name %q", name)
	}
	if q.MaxWorkers < 1 {
		return fmt.Errorf("cleat: queue %q needs at least one worker", name)
	}
	if q.RescueAfter < 0 {
		return fmt.Errorf("cleat: queue %q rescue threshold must not be negative", name)
	}
	if _, err := validTags(q.Tags); err != nil {
		return err
	}
	return nil
}

func collectKEM(keys []*KEMKey) (map[string]*KEMKey, error) {
	kem := make(map[string]*KEMKey, len(keys))
	for _, key := range keys {
		if err := addKEM(kem, key); err != nil {
			return nil, err
		}
	}
	return kem, nil
}

func addKEM(kem map[string]*KEMKey, key *KEMKey) error {
	if key == nil || key.ID == "" || key.encapsulate == nil {
		return errors.New("cleat: invalid KEM key")
	}
	if _, ok := kem[key.ID]; ok {
		return fmt.Errorf("cleat: duplicate KEM key %q", key.ID)
	}
	kem[key.ID] = key
	return nil
}

func requireProductionKeys(cfg Config, kem map[string]*KEMKey, signers map[string]*Signer, signerID string) error {
	if cfg.Profile != ProfileProduction {
		return nil
	}
	if !signerReady(signers, signerID) || !kemReady(kem, cfg.CurrentKEM) {
		return errors.New("cleat: production profile requires an ML-KEM decapsulation key and an ML-DSA-65 signing key")
	}
	return nil
}

func signerReady(signers map[string]*Signer, id string) bool {
	signer := signers[id]
	return id != "" && signer != nil && signer.key != nil
}

func kemReady(kem map[string]*KEMKey, id string) bool {
	return id != "" && kem[id] != nil
}

func copyWorkers(w *Workers) map[string]registered {
	out := map[string]registered{}
	if w == nil {
		return out
	}
	w.mu.Lock()
	defer w.mu.Unlock()
	for kind, handler := range w.m {
		out[kind] = handler
	}
	return out
}

func newClientID() (string, error) {
	var idBytes [16]byte
	if _, err := rand.Read(idBytes[:]); err != nil {
		return "", err
	}
	return hex.EncodeToString(idBytes[:]), nil
}

func copyConcurrency(queues map[string]QueueConfig) map[string]Concurrency {
	conc := map[string]Concurrency{}
	for name, q := range queues {
		if q.Concurrency == nil {
			continue
		}
		copied := *q.Concurrency
		copied.ByArgs = append([]string(nil), q.Concurrency.ByArgs...)
		conc[name] = copied
	}
	return conc
}

func workerSlots(queues map[string]QueueConfig) map[string]chan struct{} {
	sem := make(map[string]chan struct{}, len(queues))
	for name, q := range queues {
		sem[name] = make(chan struct{}, q.MaxWorkers)
	}
	return sem
}

// SetCurrentKEM selects which key seals jobs inserted after the call.
// Keys already stored stay readable through the ring passed to New.
func (c *Client) SetCurrentKEM(id string) error {
	if _, ok := c.kem[id]; !ok {
		return fmt.Errorf("cleat: unknown KEM key %q", id)
	}
	c.mu.Lock()
	c.cfg.CurrentKEM = id
	c.mu.Unlock()
	return nil
}

func (c *Client) currentKEM() *KEMKey {
	c.mu.Lock()
	id := c.cfg.CurrentKEM
	c.mu.Unlock()
	return c.kem[id]
}

// SetCurrentSigner selects which key signs jobs inserted after the call.
// Signers already in the ring keep verifying rows that name them.
func (c *Client) SetCurrentSigner(id string) error {
	if _, ok := c.signers[id]; !ok {
		return fmt.Errorf("cleat: unknown signer %q", id)
	}
	c.mu.Lock()
	c.signerID = id
	c.mu.Unlock()
	return nil
}

func (c *Client) currentSigner() *Signer {
	c.mu.Lock()
	id := c.signerID
	c.mu.Unlock()
	return c.signers[id]
}

func (c *Client) signerByID(id string) *Signer {
	return c.signers[id]
}

func collectSigners(cfg Config) (map[string]*Signer, string, error) {
	out := map[string]*Signer{}
	add := func(s *Signer) error {
		if s == nil || s.ID == "" || s.key == nil {
			return errors.New("cleat: invalid signer")
		}
		if prev, ok := out[s.ID]; ok && prev != s {
			return fmt.Errorf("cleat: duplicate signer %q", s.ID)
		}
		out[s.ID] = s
		return nil
	}
	for _, s := range cfg.Signers {
		if err := add(s); err != nil {
			return nil, "", err
		}
	}
	if cfg.Signer != nil {
		if err := add(cfg.Signer); err != nil {
			return nil, "", err
		}
	}
	current := cfg.CurrentSigner
	if current == "" && cfg.Signer != nil {
		current = cfg.Signer.ID
	}
	if current != "" && out[current] == nil {
		return nil, "", fmt.Errorf("cleat: unknown signer %q", current)
	}
	return out, current, nil
}

func (c *Client) now() time.Time {
	return c.cfg.Now().UTC().Truncate(time.Microsecond)
}

// Start launches producers and maintenance. An insert-only client returns
// without fetching. Cancelling ctx stops fetching. Start while running returns
// nil. Start after Stop launches again. Start while Stop is still waiting
// returns an error.
func (c *Client) Start(ctx context.Context) error {
	if c.cfg.Profile == ProfileProduction && (c.currentSigner() == nil || c.currentKEM() == nil) {
		return errors.New("cleat: production profile requires an ML-KEM decapsulation key and an ML-DSA-65 signing key")
	}
	if c.cfg.InsertOnly {
		return nil
	}
	// A run whose Start context was cancelled has stopped fetching but still
	// counts as running. Finish stopping it, so this Start begins a new run.
	c.lifeMu.Lock()
	stale := c.life == lifeRunning && c.ep != nil && c.ep.runCtx.Err() != nil
	c.lifeMu.Unlock()
	if stale {
		if err := c.Stop(ctx); err != nil {
			return err
		}
	}
	c.lifeMu.Lock()
	defer c.lifeMu.Unlock()
	if c.life == lifeRunning {
		return nil
	}
	if c.life == lifeStopping {
		return errors.New("cleat: client is stopping")
	}
	if err := c.publishRules(ctx); err != nil {
		return err
	}
	ep := &epoch{}
	ep.runCtx, ep.runCancel = context.WithCancel(ctx)
	ep.workCtx, ep.workCancel = context.WithCancel(context.WithoutCancel(ctx))
	c.ep = ep
	c.life = lifeRunning
	ep.producerWG.Add(1)
	go c.listen(ep)
	for name := range c.cfg.Queues {
		ep.producerWG.Add(1)
		go c.produce(ep, name)
	}
	ep.producerWG.Add(1)
	go c.maintainLoop(ep)
	go func() {
		<-ep.runCtx.Done()
		timer := time.NewTimer(c.cfg.SoftStopTimeout)
		defer timer.Stop()
		select {
		case <-timer.C:
			ep.workCancel()
		case <-ep.workCtx.Done():
		}
	}()
	return nil
}

// Stop stops fetching, releases this client's leader lease, and waits for
// running jobs until the soft-stop timeout, then cancels their contexts. A
// later Start launches producers again.
func (c *Client) Stop(ctx context.Context) error {
	c.lifeMu.Lock()
	ep := c.ep
	if ep == nil || c.life == lifeIdle {
		c.lifeMu.Unlock()
		return nil
	}
	if c.life == lifeRunning {
		c.life = lifeStopping
		ep.runCancel()
	}
	c.lifeMu.Unlock()

	producers := make(chan struct{})
	go func() {
		ep.producerWG.Wait()
		close(producers)
	}()
	select {
	case <-producers:
	case <-ctx.Done():
		ep.workCancel()
		return ctx.Err()
	}
	// Maintenance has stopped, so it cannot renew the lease after this delete.
	releaseCtx, releaseCancel := context.WithTimeout(context.WithoutCancel(ctx), 2*time.Second)
	releaseErr := c.releaseLease(releaseCtx)
	releaseCancel()
	workers := make(chan struct{})
	go func() {
		ep.workerWG.Wait()
		close(workers)
	}()
	timer := time.NewTimer(c.cfg.SoftStopTimeout)
	defer timer.Stop()
	select {
	case <-workers:
	case <-timer.C:
		ep.workCancel()
		select {
		case <-workers:
		case <-ctx.Done():
			return ctx.Err()
		}
	case <-ctx.Done():
		ep.workCancel()
		return ctx.Err()
	}
	c.lifeMu.Lock()
	if c.ep == ep {
		c.life = lifeIdle
		c.ep = nil
	}
	c.lifeMu.Unlock()
	return releaseErr
}

func (c *Client) noteInsert(ctx context.Context, res *InsertResult) {
	if res == nil || c.cfg.Hooks == nil || c.cfg.Hooks.Insert == nil {
		return
	}
	hook := c.cfg.Hooks.Insert
	c.callHook(func() { hook(ctx, res) })
}

func (c *Client) noteError(ctx context.Context, job Job, cause error) {
	if c.cfg.Hooks == nil || c.cfg.Hooks.Error == nil {
		return
	}
	hook := c.cfg.Hooks.Error
	c.callHook(func() { hook(ctx, &job, cause) })
}

func (c *Client) noteComplete(ctx context.Context, job Job) {
	if c.cfg.Hooks == nil || c.cfg.Hooks.Complete == nil {
		return
	}
	hook := c.cfg.Hooks.Complete
	c.callHook(func() { hook(ctx, &job) })
}

func (c *Client) callHook(fn func()) {
	defer func() { _ = recover() }()
	fn()
}

func (c *Client) fetchTags(queue string) []string {
	tags := c.cfg.Queues[queue].Tags
	if len(tags) == 0 {
		return []string{}
	}
	return tags
}

func (c *Client) retryWait(attempt int, cause error) time.Duration {
	if c.cfg.RetryDelay == nil {
		return c.backoff(attempt)
	}
	wait := c.cfg.RetryDelay(attempt, cause)
	if wait < 0 {
		wait = 0
	}
	return wait
}
