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

func TestBackoffDelay(t *testing.T) {
	tests := []struct {
		attempt int
		want    time.Duration
	}{
		{0, 1 * time.Second},
		{1, 2 * time.Second},
		{2, 4 * time.Second},
		{3, 8 * time.Second},
		{5, 32 * time.Second},
		{-1, 1 * time.Second},
		{1000, (1 << 30) * time.Second},
	}
	for _, tc := range tests {
		if got := BackoffDelay(tc.attempt); got != tc.want {
			t.Errorf("BackoffDelay(%d) = %v, want %v", tc.attempt, got, tc.want)
		}
	}
}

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
	tests := []struct {
		name        string
		typ         string
		maxAttempts int
		want        string
		wantErr     string
	}{
		{"success", "ok", 3, model.StatusCompleted, ""},
		{"failure retries", "fail", 3, model.StatusRetrying, "boom"},
		{"failure at max attempts dead-letters", "fail", 1, model.StatusDeadLetter, "boom"},
		{"unknown type dead-letters", "unknown", 3, model.StatusDeadLetter, `no handler for type "unknown"`},
	}
	ctx := context.Background()
	ids := make([]string, len(tests))
	for i, tc := range tests {
		j := &model.Job{ID: uuid.NewString(), Type: tc.typ, Payload: []byte(`{}`), Status: model.StatusPending, MaxAttempts: tc.maxAttempts}
		if _, _, err := s.CreateJob(ctx, j); err != nil {
			t.Fatal(err)
		}
		if err := q.Enqueue(ctx, j.ID); err != nil {
			t.Fatal(err)
		}
		ids[i] = j.ID
	}
	start := time.Now().Unix()
	pctx, cancel := context.WithCancel(ctx)
	p := NewPool(s, q, handlers, 2, time.Minute)
	p.Start(pctx)
	deadline := time.Now().Add(5 * time.Second)
	for i, tc := range tests {
		for {
			j, _ := s.GetJob(ctx, ids[i])
			if j != nil && j.Status == tc.want && j.Attempts == 1 && j.LastError == tc.wantErr {
				break
			}
			if time.Now().After(deadline) {
				t.Fatalf("%s: job = %+v, want status %s", tc.name, j, tc.want)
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
	if m, _ := mr.ZMembers(queue.DelayedKey); len(m) != 1 || m[0] != ids[1] {
		t.Fatalf("delayed = %v, want only the retrying job", m)
	}
	if score, _ := mr.ZScore(queue.DelayedKey, ids[1]); int64(score) < start+2 {
		t.Fatalf("retry score %v earlier than start+2s", score)
	}
	if l, _ := mr.List(queue.DLQKey); len(l) != 2 {
		t.Fatalf("dlq = %v, want 2 dead-lettered jobs", l)
	}
}
