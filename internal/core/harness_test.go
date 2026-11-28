package core

import (
	"context"
	"os"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/testcontainers/testcontainers-go/modules/postgres"
)

var testPool *pgxpool.Pool

func TestMain(m *testing.M) {
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
	defer cancel()

	// Fuzz targets on pure functions set CLEAT_NO_DB=1, so each fuzz worker
	// process does not start its own database.
	if os.Getenv("CLEAT_NO_DB") == "1" {
		os.Exit(m.Run())
	}
	dsn := os.Getenv("CLEAT_TEST_DATABASE_URL")
	var terminate func(context.Context) error
	if dsn == "" {
		ctr, err := postgres.Run(ctx, "postgres:17-alpine",
			postgres.WithDatabase("cleat"),
			postgres.WithUsername("cleat"),
			postgres.WithPassword("cleat"),
		)
		if err != nil {
			panic(err)
		}
		terminate = func(ctx context.Context) error { return ctr.Terminate(ctx) }
		dsn, err = ctr.ConnectionString(ctx, "sslmode=disable")
		if err != nil {
			_ = ctr.Terminate(context.Background())
			panic(err)
		}
	}

	pool, err := pgxpool.New(ctx, dsn)
	if err != nil {
		panic(err)
	}
	deadline := time.Now().Add(30 * time.Second)
	for {
		err = pool.Ping(ctx)
		if err == nil {
			break
		}
		if time.Now().After(deadline) {
			panic(err)
		}
		time.Sleep(200 * time.Millisecond)
	}
	if err := Migrate(ctx, pool); err != nil {
		panic(err)
	}
	testPool = pool
	code := m.Run()
	pool.Close()
	if terminate != nil {
		_ = terminate(context.Background())
	}
	os.Exit(code)
}

func reset(t *testing.T) {
	t.Helper()
	_, err := testPool.Exec(context.Background(), `TRUNCATE cleat_job, cleat_queue, cleat_leader, cleat_workflow, cleat_signal, cleat_periodic_schedule`)
	if err != nil {
		t.Fatal(err)
	}
}

func newDev(t *testing.T, cfg Config) *Client {
	t.Helper()
	cfg.Profile = ProfileDev
	if cfg.PollInterval == 0 {
		cfg.PollInterval = 15 * time.Millisecond
	}
	client, err := New(testPool, cfg)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		_ = client.Stop(ctx)
	})
	return client
}

func jobRow(t *testing.T, id int64) (state string, attempt int, finalized *time.Time, scheduled time.Time) {
	t.Helper()
	err := testPool.QueryRow(context.Background(), `
		SELECT state, attempt, finalized_at, scheduled_at FROM cleat_job WHERE id = $1`, id,
	).Scan(&state, &attempt, &finalized, &scheduled)
	if err != nil {
		t.Fatal(err)
	}
	return state, attempt, finalized, scheduled
}

func countJobs(t *testing.T) int {
	t.Helper()
	var n int
	if err := testPool.QueryRow(context.Background(), `SELECT count(*) FROM cleat_job`).Scan(&n); err != nil {
		t.Fatal(err)
	}
	return n
}

func waitFor(t *testing.T, timeout time.Duration, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		if cond() {
			return
		}
		time.Sleep(15 * time.Millisecond)
	}
	t.Fatal("timed out waiting for condition")
}

type constReader byte

func (c constReader) Read(p []byte) (int, error) {
	for i := range p {
		p[i] = byte(c)
	}
	return len(p), nil
}
