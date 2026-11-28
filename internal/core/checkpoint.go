package core

import (
	"context"
	"errors"
)

type ckptKey struct{}

// SaveCheckpoint stores progress on the running job. A later attempt receives it
// on Job.Checkpoint.
func SaveCheckpoint(ctx context.Context, data []byte) error {
	fn, ok := ctx.Value(ckptKey{}).(func(context.Context, []byte) error)
	if !ok {
		return errors.New("cleat: SaveCheckpoint must be called from a handler")
	}
	return fn(ctx, data)
}
