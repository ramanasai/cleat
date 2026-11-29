package core

import (
	"context"
	"os"
	"strings"
	"testing"
)

func TestMigrateTwiceAndConstraints(t *testing.T) {
	reset(t)
	ctx := context.Background()
	if err := Migrate(ctx, testPool); err != nil {
		t.Fatal(err)
	}
	if err := Migrate(ctx, testPool); err != nil {
		t.Fatalf("second migrate: %v", err)
	}
	var versions int
	if err := testPool.QueryRow(ctx, `SELECT count(*) FROM cleat_migration`).Scan(&versions); err != nil {
		t.Fatal(err)
	}
	if versions != 10 {
		t.Fatalf("versions = %d", versions)
	}
	for _, name := range []string{"cleat_job_fetch", "cleat_job_task", "cleat_job_tags"} {
		var index string
		if err := testPool.QueryRow(ctx, `SELECT indexname FROM pg_indexes WHERE indexname = $1`, name).Scan(&index); err != nil {
			t.Fatal(err)
		}
	}

	_, err := testPool.Exec(ctx, `
		INSERT INTO cleat_job (state, max_attempts, kind, queue, scheduled_at, args)
		VALUES ('completed', 1, 'k', 'default', now(), '{"a":1}')`)
	if err == nil {
		t.Fatal("completed row without finalized_at was stored")
	}

	_, err = testPool.Exec(ctx, `
		INSERT INTO cleat_job (state, max_attempts, kind, queue, scheduled_at, args)
		VALUES ('available', 1, 'plain', 'default', now(), '{"a":1}')`)
	if err != nil {
		t.Fatal(err)
	}
	_, err = testPool.Exec(ctx, `
		INSERT INTO cleat_job (
			state, max_attempts, kind, queue, scheduled_at,
			args_ciphertext, args_nonce, kem_param, kem_key_id, kem_ciphertext,
			sig_param, sig_key_id, signature
		) VALUES (
			'available', 1, 'sealed', 'default', now(),
			'\x01', '\x020000000000', 'ML-KEM-768', 'k', '\x03',
			'ML-DSA-65', 's', '\x04'
		)`)
	if err != nil {
		t.Fatal(err)
	}
	_, err = testPool.Exec(ctx, `
		INSERT INTO cleat_job (state, max_attempts, kind, queue, scheduled_at, args, args_ciphertext)
		VALUES ('available', 1, 'both', 'default', now(), '{"a":1}', '\x00')`)
	if err == nil {
		t.Fatal("row with plaintext and ciphertext was stored")
	}
}

func TestPackageDocNamesAlgorithms(t *testing.T) {
	body, err := os.ReadFile("../../doc.go")
	if err != nil {
		t.Fatal(err)
	}
	text := string(body)
	for _, needle := range []string{"Go 1.27.4", "ProfileDev", "ProfileProduction", "ML-KEM-768", "ML-KEM-1024", "ML-DSA-65", "skip a cron boundary"} {
		if !strings.Contains(text, needle) {
			t.Fatalf("package doc missing %q", needle)
		}
	}
}

func TestModuleSumHasNoExternalPQC(t *testing.T) {
	body, err := os.ReadFile("../../go.sum")
	if err != nil {
		t.Fatal(err)
	}
	text := string(body)
	for _, needle := range []string{"cloudflare/circl", "filippo.io/mlkem", "circl"} {
		if strings.Contains(text, needle) {
			t.Fatalf("go.sum contains %q", needle)
		}
	}
}
