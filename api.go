package cleat

import (
	"context"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/ramanasai/cleat/internal/core"
)

const (
	// StateAvailable is ready to run.
	StateAvailable = core.StateAvailable
	// StateScheduled waits for its scheduled time.
	StateScheduled = core.StateScheduled
	// StateRunning is locked by a worker.
	StateRunning = core.StateRunning
	// StateRetryable waits for a retry.
	StateRetryable = core.StateRetryable
	// StateCompleted finished successfully.
	StateCompleted = core.StateCompleted
	// StateCancelled was cancelled.
	StateCancelled = core.StateCancelled
	// StateDiscarded will not be retried.
	StateDiscarded = core.StateDiscarded
	// StatePending is staged and is not fetched or deleted by retention.
	StatePending = core.StatePending

	// DefaultQueue is the queue used when an insert does not name one.
	DefaultQueue = core.DefaultQueue
	// DefaultMaxAttempts includes the first run.
	DefaultMaxAttempts = core.DefaultMaxAttempts

	// ParamMLKEM768 is the default production encapsulation parameter set (FIPS 203).
	ParamMLKEM768 = core.ParamMLKEM768
	// ParamMLKEM1024 is the larger production encapsulation parameter set (FIPS 203).
	ParamMLKEM1024 = core.ParamMLKEM1024
	// ParamMLDSA65 is the production signature parameter set (FIPS 204).
	ParamMLDSA65 = core.ParamMLDSA65

	// ProfileProduction encrypts arguments and signs each job. It is the zero value.
	ProfileProduction = core.ProfileProduction
	// ProfileDev stores plaintext arguments and must be selected explicitly.
	ProfileDev = core.ProfileDev
)

// Profile selects how job arguments are stored.
type Profile = core.Profile

// QueueConfig limits how many jobs one client runs for a queue.
type QueueConfig = core.QueueConfig

// Config configures a client. The zero Profile is production.
type Config = core.Config

// Handler runs one job. Args are plaintext for the dev profile and decrypted
// for the production profile.
type Handler = core.Handler

// Job is the view of a row passed to a handler.
type Job = core.Job

// Workers registers handlers before they are copied into a client.
type Workers = core.Workers

// Client inserts jobs and, unless it is insert-only, works them.
type Client = core.Client

// InsertOpts selects queue, priority, schedule, attempt limit, and uniqueness.
type InsertOpts = core.InsertOpts

// UniqueOpts chooses which job properties must not already exist.
type UniqueOpts = core.UniqueOpts

// InsertResult is the stored job, or the existing job when uniqueness rejects a duplicate.
type InsertResult = core.InsertResult

// RetryDelay chooses the wait after a failed attempt.
type RetryDelay = core.RetryDelay

// Hooks observes inserts, handler errors, and successful completions.
type Hooks = core.Hooks

// Record is one stored job.
type Record = core.Record

// ListOpts filters a job list.
type ListOpts = core.ListOpts

// QueueCount is how many jobs one queue holds in each state.
type QueueCount = core.QueueCount

// CountOpts selects which queues to count.
type CountOpts = core.CountOpts

// KEMKey is an ML-KEM decapsulation key used to seal and open job arguments.
type KEMKey = core.KEMKey

// Signer is an ML-DSA-65 key that signs stored jobs.
type Signer = core.Signer

// Periodic is a schedule inserted only by the leader.
type Periodic = core.Periodic

// SequenceOpts runs one job at a time for a key.
type SequenceOpts = core.SequenceOpts

// Concurrency limits running jobs globally and inside one client.
type Concurrency = core.Concurrency

// BatchItem is one job in InsertMany.
type BatchItem = core.BatchItem

// WorkflowTask is one node inserted by InsertWorkflow.
type WorkflowTask = core.WorkflowTask

// Workflow is a set of tasks inserted together.
type Workflow = core.Workflow

// WorkflowStatus is a workflow and the state of each task.
type WorkflowStatus = core.WorkflowStatus

// TaskStatus is one task inside a workflow status.
type TaskStatus = core.TaskStatus

// NewWorkers returns an empty registry.
func NewWorkers() *Workers { return core.NewWorkers() }

// HandleJSON registers a handler that receives args decoded into T.
func HandleJSON[T any](w *Workers, kind string, fn func(context.Context, *Job, T) error) error {
	return core.HandleJSON(w, kind, fn)
}

// New builds a client. The pool is not closed by the client.
func New(pool *pgxpool.Pool, cfg Config) (*Client, error) { return core.New(pool, cfg) }

// Migrate applies the schema. Each version commits in its own transaction.
func Migrate(ctx context.Context, pool *pgxpool.Pool) error { return core.Migrate(ctx, pool) }

// Snooze asks the client to run the same job later without consuming an attempt.
func Snooze(d time.Duration) error { return core.Snooze(d) }

// NewKEMKey768 generates an ML-KEM-768 decapsulation key.
func NewKEMKey768(id string) (*KEMKey, error) { return core.NewKEMKey768(id) }

// NewKEMKey1024 generates an ML-KEM-1024 decapsulation key.
func NewKEMKey1024(id string) (*KEMKey, error) { return core.NewKEMKey1024(id) }

// NewSigner generates an ML-DSA-65 signing key.
func NewSigner(id string) (*Signer, error) { return core.NewSigner(id) }

// LoadKEMKey rebuilds a decapsulation key from the seed returned by KEMKey.Bytes.
func LoadKEMKey(id, param string, seed []byte) (*KEMKey, error) {
	return core.LoadKEMKey(id, param, seed)
}

// LoadSigner rebuilds an ML-DSA-65 key from the seed returned by Signer.Bytes.
func LoadSigner(id string, seed []byte) (*Signer, error) { return core.LoadSigner(id, seed) }

// SaveCheckpoint stores handler progress on the running job.
func SaveCheckpoint(ctx context.Context, data []byte) error { return core.SaveCheckpoint(ctx, data) }
