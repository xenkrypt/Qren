package api

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"strings"
	"testing"

	"github.com/alicebob/miniredis/v2"
	"github.com/redis/go-redis/v9"
	"github.com/xenkrypt/qren/internal/model"
	"github.com/xenkrypt/qren/internal/queue"
	"github.com/xenkrypt/qren/internal/store"
)

func setup(t *testing.T) (http.Handler, *miniredis.Miniredis) {
	h, mr, _ := setupWithStore(t)
	return h, mr
}

func setupWithStore(t *testing.T) (http.Handler, *miniredis.Miniredis, *store.Store) {
	t.Helper()
	mr := miniredis.RunT(t)
	rdb := redis.NewClient(&redis.Options{Addr: mr.Addr()})
	t.Cleanup(func() { rdb.Close() })
	s, err := store.Open(filepath.Join(t.TempDir(), "test.db"))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { s.Close() })
	return NewRouter(s, queue.New(rdb), 4), mr, s
}

func do(h http.Handler, method, path, body string) *httptest.ResponseRecorder {
	req := httptest.NewRequest(method, path, strings.NewReader(body))
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	return rec
}

func decodeJob(t *testing.T, rec *httptest.ResponseRecorder) model.Job {
	t.Helper()
	var j model.Job
	if err := json.Unmarshal(rec.Body.Bytes(), &j); err != nil {
		t.Fatalf("decode %q: %v", rec.Body.String(), err)
	}
	return j
}

func TestCreateJob(t *testing.T) {
	tests := []struct {
		name string
		body string
		want int
	}{
		{"valid", `{"type":"send_email","payload":{"to":"a@b.c"}}`, http.StatusAccepted},
		{"no payload defaults", `{"type":"send_email"}`, http.StatusAccepted},
		{"missing type", `{"payload":{}}`, http.StatusBadRequest},
		{"bad json", `{`, http.StatusBadRequest},
		{"negative max_attempts", `{"type":"x","max_attempts":-1}`, http.StatusBadRequest},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			h, mr := setup(t)
			rec := do(h, "POST", "/jobs", tc.body)
			if rec.Code != tc.want {
				t.Fatalf("code = %d, want %d, body %s", rec.Code, tc.want, rec.Body)
			}
			if tc.want == http.StatusAccepted {
				j := decodeJob(t, rec)
				if j.Status != model.StatusPending || j.MaxAttempts != 3 {
					t.Fatalf("job = %+v", j)
				}
				if l, _ := mr.List(queue.PendingKey); len(l) != 1 || l[0] != j.ID {
					t.Fatalf("queue = %v", l)
				}
			}
		})
	}
}

func TestIdempotentCreate(t *testing.T) {
	h, mr := setup(t)
	body := `{"type":"send_email","idempotency_key":"abc"}`
	first := do(h, "POST", "/jobs", body)
	second := do(h, "POST", "/jobs", body)
	if first.Code != http.StatusAccepted || second.Code != http.StatusOK {
		t.Fatalf("codes = %d, %d; want 202, 200", first.Code, second.Code)
	}
	if decodeJob(t, first).ID != decodeJob(t, second).ID {
		t.Fatal("deduplicated request returned a different job")
	}
	if l, _ := mr.List(queue.PendingKey); len(l) != 1 {
		t.Fatalf("enqueued %d times, want 1", len(l))
	}
}

func TestKeylessJobsNotDeduplicated(t *testing.T) {
	h, _ := setup(t)
	a := do(h, "POST", "/jobs", `{"type":"send_email"}`)
	b := do(h, "POST", "/jobs", `{"type":"send_email"}`)
	if a.Code != http.StatusAccepted || b.Code != http.StatusAccepted || decodeJob(t, a).ID == decodeJob(t, b).ID {
		t.Fatalf("keyless jobs should be independent: %d %d", a.Code, b.Code)
	}
}

func TestGetJob(t *testing.T) {
	h, _ := setup(t)
	created := decodeJob(t, do(h, "POST", "/jobs", `{"type":"send_email"}`))
	if rec := do(h, "GET", "/jobs/"+created.ID, ""); rec.Code != http.StatusOK || decodeJob(t, rec).ID != created.ID {
		t.Fatalf("get existing: %d %s", rec.Code, rec.Body)
	}
	if rec := do(h, "GET", "/jobs/nope", ""); rec.Code != http.StatusNotFound {
		t.Fatalf("get missing: %d", rec.Code)
	}
}

func TestListJobs(t *testing.T) {
	h, _ := setup(t)
	for i := 0; i < 3; i++ {
		do(h, "POST", "/jobs", `{"type":"send_email"}`)
	}
	tests := []struct {
		query string
		code  int
		count int
	}{
		{"", 200, 3},
		{"?limit=2", 200, 2},
		{"?status=PENDING", 200, 3},
		{"?status=COMPLETED", 200, 0},
		{"?status=BOGUS", 400, 0},
		{"?limit=abc", 400, 0},
		{"?limit=0", 400, 0},
	}
	for _, tc := range tests {
		rec := do(h, "GET", "/jobs"+tc.query, "")
		if rec.Code != tc.code {
			t.Fatalf("%s: code = %d, want %d", tc.query, rec.Code, tc.code)
		}
		if tc.code == 200 {
			var jobs []model.Job
			if err := json.Unmarshal(rec.Body.Bytes(), &jobs); err != nil || len(jobs) != tc.count {
				t.Fatalf("%s: got %d jobs, err %v, want %d", tc.query, len(jobs), err, tc.count)
			}
		}
	}
}

func TestStats(t *testing.T) {
	h, _ := setup(t)
	do(h, "POST", "/jobs", `{"type":"send_email"}`)
	do(h, "POST", "/jobs", `{"type":"send_email"}`)
	rec := do(h, "GET", "/stats", "")
	var st model.StatsResponse
	if rec.Code != http.StatusOK || json.Unmarshal(rec.Body.Bytes(), &st) != nil {
		t.Fatalf("stats: %d %s", rec.Code, rec.Body)
	}
	if st.Workers != 4 || st.UptimeSeconds < 0 {
		t.Fatalf("workers=%d uptime=%d", st.Workers, st.UptimeSeconds)
	}
	if st.Jobs[model.StatusPending] != 2 || st.Queues[queue.PendingKey] != 2 || st.Queues[queue.DLQKey] != 0 {
		t.Fatalf("stats = %+v", st)
	}
}

func TestRetryJob(t *testing.T) {
	h, mr, s := setupWithStore(t)
	ctx := context.Background()
	dead := decodeJob(t, do(h, "POST", "/jobs", `{"type":"flaky_task"}`))
	mr.Del(queue.PendingKey)
	mr.Lpush(queue.DLQKey, dead.ID)
	if err := s.UpdateJobStatus(ctx, dead.ID, model.StatusDeadLetter, 3, "boom"); err != nil {
		t.Fatal(err)
	}
	pending := decodeJob(t, do(h, "POST", "/jobs", `{"type":"flaky_task"}`))
	tests := []struct {
		name string
		id   string
		want int
	}{
		{"missing job", "nope", http.StatusNotFound},
		{"non-DLQ job", pending.ID, http.StatusConflict},
		{"dead-lettered job", dead.ID, http.StatusOK},
		{"already retried", dead.ID, http.StatusConflict},
	}
	for _, tc := range tests {
		rec := do(h, "POST", "/jobs/"+tc.id+"/retry", "")
		if rec.Code != tc.want {
			t.Fatalf("%s: code = %d, want %d, body %s", tc.name, rec.Code, tc.want, rec.Body)
		}
		if tc.want == http.StatusOK {
			if j := decodeJob(t, rec); j.Status != model.StatusPending || j.Attempts != 0 || j.LastError != "" {
				t.Fatalf("%s: job = %+v", tc.name, j)
			}
		}
	}
	if l, _ := mr.List(queue.DLQKey); len(l) != 0 {
		t.Fatalf("dlq = %v, want empty", l)
	}
	if l, _ := mr.List(queue.PendingKey); len(l) != 2 || l[0] != dead.ID {
		t.Fatalf("pending = %v, want retried job pushed on top of the other", l)
	}
}

func TestIndex(t *testing.T) {
	h, _ := setup(t)
	rec := do(h, "GET", "/", "")
	if rec.Code != http.StatusOK || !strings.HasPrefix(rec.Header().Get("Content-Type"), "text/html") || !strings.Contains(rec.Body.String(), "Qren") {
		t.Fatalf("index: %d %s", rec.Code, rec.Header().Get("Content-Type"))
	}
	if rec := do(h, "GET", "/nope", ""); rec.Code != http.StatusNotFound {
		t.Fatalf("unknown path: %d, want 404", rec.Code)
	}
}

func TestMetricsEndpoint(t *testing.T) {
	h, _ := setup(t)
	do(h, "POST", "/jobs", `{"type":"send_email","idempotency_key":"m1"}`)
	do(h, "POST", "/jobs", `{"type":"send_email","idempotency_key":"m1"}`) // duplicate
	rec := do(h, "GET", "/metrics", "")
	if rec.Code != http.StatusOK {
		t.Fatalf("status = %d", rec.Code)
	}
	if ct := rec.Header().Get("Content-Type"); !strings.HasPrefix(ct, "text/plain; version=0.0.4") {
		t.Fatalf("content-type = %q", ct)
	}
	body := rec.Body.String()
	for _, want := range []string{
		"# TYPE qren_jobs_submitted_total counter",
		"# TYPE qren_job_duration_seconds histogram",
		`qren_queue_depth{queue="qren:pending"} 1`,
		`qren_jobs{status="PENDING"} 1`,
		"qren_workers 4",
	} {
		if !strings.Contains(body, want) {
			t.Errorf("metrics missing %q\n%s", want, body)
		}
	}
}
