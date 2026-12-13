package worker

import (
	"context"
	"errors"
	"path/filepath"
	"testing"
	"time"

	"github.com/alicebob/miniredis/v2"
	"github.com/google/uuid"
	"github.com/redis/go-redis/v9"
	"github.com/xenkrypt/qren/internal/model"
	"github.com/xenkrypt/qren/internal/queue"
	"github.com/xenkrypt/qren/internal/store"
)

func TestPoolProcessesJobs(t *testing.T) {
	mr := miniredis.RunT(t)
	rdb := redis.NewClient(&redis.Options{Addr: mr.Addr()})
	defer rdb.Close()
	s, err := store.Open(filepath.Join(t.TempDir(), "test.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	q := queue.New(rdb)
	handlers := map[string]Handler{
		"ok":   func(context.Context, *model.Job) error { return nil },
		"fail": func(context.Context, *model.Job) error { return errors.New("boom") },
	}
	ctx := context.Background()
	want := map[string]string{}
	for _, typ := range []string{"ok", "fail", "unknown"} {
		j := &model.Job{ID: uuid.NewString(), Type: typ, Payload: []byte(`{}`), Status: model.StatusPending, MaxAttempts: 3}
		if _, _, err := s.CreateJob(ctx, j); err != nil {
			t.Fatal(err)
		}
		if err := q.Enqueue(ctx, j.ID); err != nil {
			t.Fatal(err)
		}
		want[j.ID] = map[string]string{"ok": model.StatusCompleted, "fail": model.StatusDeadLetter, "unknown": model.StatusDeadLetter}[typ]
	}
	pctx, cancel := context.WithCancel(ctx)
	p := NewPool(s, q, handlers, 2, time.Minute)
	p.Start(pctx)
	deadline := time.Now().Add(5 * time.Second)
	for id, st := range want {
		for {
			j, _ := s.GetJob(ctx, id)
			if j != nil && j.Status == st && j.Attempts == 1 {
				break
			}
			if time.Now().After(deadline) {
				t.Fatalf("job %s: status %v, want %s", id, j, st)
			}
			time.Sleep(10 * time.Millisecond)
		}
	}
	cancel()
	p.Wait()
	if l, _ := mr.List(queue.ProcessingKey); len(l) != 0 {
		t.Fatalf("processing not empty after ack: %v", l)
	}
	if mr.Exists(queue.LeasesKey) {
		t.Fatal("leases not cleared after ack")
	}
}
