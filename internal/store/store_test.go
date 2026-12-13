package store

import (
	"context"
	"errors"
	"path/filepath"
	"testing"

	"github.com/google/uuid"
	"github.com/xenkrypt/qren/internal/model"
)

func newTestStore(t *testing.T) *Store {
	t.Helper()
	s, err := Open(filepath.Join(t.TempDir(), "test.db"))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { s.Close() })
	return s
}

func newJob(key string) *model.Job {
	return &model.Job{ID: uuid.NewString(), Type: "send_email", Payload: []byte(`{"to":"a@b.c"}`),
		Status: model.StatusPending, MaxAttempts: 3, IdempotencyKey: key}
}

func TestCreateJobIdempotency(t *testing.T) {
	tests := []struct {
		name        string
		keys        []string
		wantCreated []bool
		wantSameID  bool
	}{
		{"duplicate key returns existing", []string{"k1", "k1"}, []bool{true, false}, true},
		{"different keys both created", []string{"k1", "k2"}, []bool{true, true}, false},
		{"multiple empty keys all created", []string{"", "", ""}, []bool{true, true, true}, false},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			s := newTestStore(t)
			ctx := context.Background()
			var first *model.Job
			for i, k := range tc.keys {
				got, created, err := s.CreateJob(ctx, newJob(k))
				if err != nil {
					t.Fatalf("create %d: %v", i, err)
				}
				if created != tc.wantCreated[i] {
					t.Fatalf("create %d: created=%v want %v", i, created, tc.wantCreated[i])
				}
				if first == nil {
					first = got
				} else if (got.ID == first.ID) != tc.wantSameID {
					t.Fatalf("create %d: same ID = %v, want %v", i, got.ID == first.ID, tc.wantSameID)
				}
			}
		})
	}
}

func TestGetJobAndNotFound(t *testing.T) {
	s := newTestStore(t)
	ctx := context.Background()
	j := newJob("k")
	if _, _, err := s.CreateJob(ctx, j); err != nil {
		t.Fatal(err)
	}
	got, err := s.GetJob(ctx, j.ID)
	if err != nil || got.IdempotencyKey != "k" || string(got.Payload) != `{"to":"a@b.c"}` {
		t.Fatalf("got %+v, err %v", got, err)
	}
	if _, err := s.GetJob(ctx, "missing"); !errors.Is(err, ErrNotFound) {
		t.Fatalf("err = %v, want ErrNotFound", err)
	}
}

func TestUpdateJobStatus(t *testing.T) {
	tests := []struct {
		name     string
		status   string
		attempts int
		lastErr  string
	}{
		{"processing", model.StatusProcessing, 1, ""},
		{"completed", model.StatusCompleted, 1, ""},
		{"dead letter with error", model.StatusDeadLetter, 2, "boom"},
	}
	s := newTestStore(t)
	ctx := context.Background()
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			j := newJob("")
			if _, _, err := s.CreateJob(ctx, j); err != nil {
				t.Fatal(err)
			}
			if err := s.UpdateJobStatus(ctx, j.ID, tc.status, tc.attempts, tc.lastErr); err != nil {
				t.Fatal(err)
			}
			got, _ := s.GetJob(ctx, j.ID)
			if got.Status != tc.status || got.Attempts != tc.attempts || got.LastError != tc.lastErr {
				t.Fatalf("got %+v", got)
			}
		})
	}
	if err := s.UpdateJobStatus(ctx, "missing", model.StatusCompleted, 0, ""); !errors.Is(err, ErrNotFound) {
		t.Fatalf("err = %v, want ErrNotFound", err)
	}
}

func TestListJobsAndCounts(t *testing.T) {
	s := newTestStore(t)
	ctx := context.Background()
	for i := 0; i < 3; i++ {
		j := newJob("")
		s.CreateJob(ctx, j)
		if i == 0 {
			s.UpdateJobStatus(ctx, j.ID, model.StatusCompleted, 1, "")
		}
	}
	tests := []struct {
		status string
		limit  int
		want   int
	}{{"", 10, 3}, {"", 2, 2}, {model.StatusPending, 10, 2}, {model.StatusCompleted, 10, 1}, {model.StatusDeadLetter, 10, 0}}
	for _, tc := range tests {
		got, err := s.ListJobs(ctx, tc.status, tc.limit)
		if err != nil || len(got) != tc.want {
			t.Fatalf("status=%q limit=%d: got %d jobs, err %v, want %d", tc.status, tc.limit, len(got), err, tc.want)
		}
	}
	counts, err := s.GetStatusCounts(ctx)
	if err != nil || counts[model.StatusPending] != 2 || counts[model.StatusCompleted] != 1 || counts[model.StatusRetrying] != 0 {
		t.Fatalf("counts = %v, err %v", counts, err)
	}
}
