// Production seals arguments with ML-KEM and signs the job with ML-DSA-65.
// Bytes returns the seed to store. LoadKEMKey and LoadSigner rebuild the same
// keys in the next process. The handler receives decrypted JSON.
//
//	CLEAT_DATABASE_URL=postgres://... go run ./examples/production
package main

import (
	"context"
	"fmt"
	"log"
	"time"

	"github.com/ramanasai/cleat"
	"github.com/ramanasai/cleat/examples/internal/run"
)

func main() {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	pool, err := run.Open(ctx)
	if err != nil {
		log.Fatal(err)
	}
	defer pool.Close()
	if err := run.ClearKind(ctx, pool, "seal-send"); err != nil {
		log.Fatal(err)
	}

	kem, err := cleat.NewKEMKey768("kem-1")
	if err != nil {
		log.Fatal(err)
	}
	kemSeed, err := kem.Bytes()
	if err != nil {
		log.Fatal(err)
	}
	loadedKEM, err := cleat.LoadKEMKey(kem.ID, kem.Param, kemSeed)
	if err != nil {
		log.Fatal(err)
	}
	signer, err := cleat.NewSigner("sig-1")
	if err != nil {
		log.Fatal(err)
	}
	sigSeed, err := signer.Bytes()
	if err != nil {
		log.Fatal(err)
	}
	loadedSigner, err := cleat.LoadSigner(signer.ID, sigSeed)
	if err != nil {
		log.Fatal(err)
	}
	fmt.Printf("store the seeds outside the process: kem %d bytes, signer %d bytes\n", len(kemSeed), len(sigSeed))

	done := make(chan struct{})
	workers := cleat.NewWorkers()
	if err := workers.Add("seal-send", func(ctx context.Context, job *cleat.Job) error {
		fmt.Printf("opened %s\n", job.Args)
		close(done)
		return nil
	}); err != nil {
		log.Fatal(err)
	}
	client, err := cleat.New(pool, cleat.Config{
		Workers:      workers,
		KEMKeys:      []*cleat.KEMKey{loadedKEM},
		CurrentKEM:   loadedKEM.ID,
		Signer:       loadedSigner,
		PollInterval: 20 * time.Millisecond,
	})
	if err != nil {
		log.Fatal(err)
	}
	if err := client.Start(ctx); err != nil {
		log.Fatal(err)
	}
	defer client.Stop(context.Background())

	if _, err := client.Insert(ctx, "seal-send", []byte(`{"to":"a@example.com"}`), nil); err != nil {
		log.Fatal(err)
	}
	select {
	case <-done:
	case <-ctx.Done():
		log.Fatal("sealed job was not worked")
	}
}
