package worker

import (
	"context"
	"errors"
	"math/rand"
	"time"

	"github.com/xenkrypt/qren/internal/model"
)

type Handler func(ctx context.Context, job *model.Job) error

func DefaultHandlers() map[string]Handler {
	return map[string]Handler{
		"send_email":       func(ctx context.Context, _ *model.Job) error { return sleep(ctx, 30*time.Millisecond) },
		"webhook_delivery": func(ctx context.Context, _ *model.Job) error { return sleep(ctx, 50*time.Millisecond) },
		"flaky_task": func(ctx context.Context, _ *model.Job) error {
			if err := sleep(ctx, 30*time.Millisecond); err != nil {
				return err
			}
			if rand.Float64() < 0.3 {
				return errors.New("flaky_task: simulated failure")
			}
			return nil
		},
	}
}

func sleep(ctx context.Context, d time.Duration) error {
	t := time.NewTimer(d)
	defer t.Stop()
	select {
	case <-t.C:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}
