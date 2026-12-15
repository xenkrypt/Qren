package queue

import (
	"context"
	"strconv"
	"sync"
	"testing"
	"time"

	"github.com/alicebob/miniredis/v2"
	"github.com/redis/go-redis/v9"
)

func setup(t *testing.T) (*Queue, *miniredis.Miniredis) {
	t.Helper()
	mr := miniredis.RunT(t)
	rdb := redis.NewClient(&redis.Options{Addr: mr.Addr()})
	t.Cleanup(func() { rdb.Close() })
	return New(rdb), mr
}

func TestLeaseJob(t *testing.T) {
	q, mr := setup(t)
	ctx := context.Background()
	q.Enqueue(ctx, "a")
	q.Enqueue(ctx, "b")
	before := time.Now()
	id, err := q.LeaseJob(ctx, time.Minute)
	if err != nil || id != "a" {
		t.Fatalf("lease = %q, %v; want oldest job a", id, err)
	}
	if l, _ := mr.List(PendingKey); len(l) != 1 || l[0] != "b" {
		t.Fatalf("pending = %v", l)
	}
	if l, _ := mr.List(ProcessingKey); len(l) != 1 || l[0] != "a" {
		t.Fatalf("processing = %v", l)
	}
	expiry, _ := strconv.ParseInt(mr.HGet(LeasesKey, "a"), 10, 64)
	if expiry < before.Add(time.Minute).Unix() || expiry > time.Now().Add(time.Minute).Unix() {
		t.Fatalf("lease expiry %d out of range", expiry)
	}
}

func TestAckJob(t *testing.T) {
	q, mr := setup(t)
	ctx := context.Background()
	q.Enqueue(ctx, "a")
	q.Enqueue(ctx, "b")
	q.LeaseJob(ctx, time.Minute)
	q.LeaseJob(ctx, time.Minute)
	if err := q.AckJob(ctx, "a"); err != nil {
		t.Fatal(err)
	}
	if l, _ := mr.List(ProcessingKey); len(l) != 1 || l[0] != "b" {
		t.Fatalf("processing = %v, want only b", l)
	}
	if mr.HGet(LeasesKey, "a") != "" || mr.HGet(LeasesKey, "b") == "" {
		t.Fatal("ack should clear only a's lease")
	}
}

func TestReaper(t *testing.T) {
	q, mr := setup(t)
	ctx := context.Background()
	for _, id := range []string{"active", "expired"} {
		q.Enqueue(ctx, id)
		if _, err := q.LeaseJob(ctx, time.Hour); err != nil {
			t.Fatal(err)
		}
	}
	mr.HSet(LeasesKey, "expired", strconv.FormatInt(time.Now().Add(-time.Minute).Unix(), 10))
	var reclaimed []string
	r := NewReaper(q, func(_ context.Context, id string) error { reclaimed = append(reclaimed, id); return nil })
	if err := r.reapOnce(ctx); err != nil {
		t.Fatal(err)
	}
	if l, _ := mr.List(PendingKey); len(l) != 1 || l[0] != "expired" {
		t.Fatalf("pending = %v, want [expired]", l)
	}
	if l, _ := mr.List(ProcessingKey); len(l) != 1 || l[0] != "active" {
		t.Fatalf("processing = %v, want [active]", l)
	}
	if mr.HGet(LeasesKey, "expired") != "" || mr.HGet(LeasesKey, "active") == "" {
		t.Fatal("only the expired lease should be removed")
	}
	if len(reclaimed) != 1 || reclaimed[0] != "expired" {
		t.Fatalf("callback ids = %v", reclaimed)
	}
	if err := r.reapOnce(ctx); err != nil {
		t.Fatal(err)
	}
	if l, _ := mr.List(PendingKey); len(l) != 1 {
		t.Fatalf("second pass changed pending: %v", l)
	}
}

func TestReaperStopsOnCancel(t *testing.T) {
	q, _ := setup(t)
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() { NewReaper(q, nil).Start(ctx); close(done) }()
	cancel()
	select {
	case <-done:
	case <-time.After(time.Second):
		t.Fatal("reaper did not stop")
	}
}

func TestScheduler(t *testing.T) {
	q, mr := setup(t)
	ctx := context.Background()
	now := time.Now().Unix()
	mr.ZAdd(DelayedKey, float64(now-5), "due")
	mr.ZAdd(DelayedKey, float64(now), "due-now")
	mr.ZAdd(DelayedKey, float64(now+3600), "future")
	var due []string
	s := NewScheduler(q, func(_ context.Context, id string) error { due = append(due, id); return nil })
	if err := s.promoteDue(ctx); err != nil {
		t.Fatal(err)
	}
	if l, _ := mr.List(PendingKey); len(l) != 2 {
		t.Fatalf("pending = %v, want due and due-now", l)
	}
	if m, _ := mr.ZMembers(DelayedKey); len(m) != 1 || m[0] != "future" {
		t.Fatalf("delayed = %v, want [future]", m)
	}
	if len(due) != 2 {
		t.Fatalf("callback ids = %v", due)
	}
}

func TestSchedulerStopsOnCancel(t *testing.T) {
	q, _ := setup(t)
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() { NewScheduler(q, nil).Start(ctx); close(done) }()
	cancel()
	select {
	case <-done:
	case <-time.After(time.Second):
		t.Fatal("scheduler did not stop")
	}
}

func TestRetryAndDLQ(t *testing.T) {
	q, mr := setup(t)
	ctx := context.Background()
	want := time.Now().Add(4 * time.Second).Unix()
	if err := q.ScheduleRetry(ctx, "a", 4*time.Second); err != nil {
		t.Fatal(err)
	}
	if score, _ := mr.ZScore(DelayedKey, "a"); int64(score) < want || int64(score) > want+1 {
		t.Fatalf("score = %v, want ~%d", score, want)
	}
	q.MoveToDLQ(ctx, "a")
	if l, _ := mr.List(DLQKey); len(l) != 1 {
		t.Fatalf("dlq = %v", l)
	}
	if err := q.RequeueFromDLQ(ctx, "a"); err != nil {
		t.Fatal(err)
	}
	if l, _ := mr.List(DLQKey); len(l) != 0 {
		t.Fatalf("dlq = %v, want empty", l)
	}
	if l, _ := mr.List(PendingKey); len(l) != 1 || l[0] != "a" {
		t.Fatalf("pending = %v", l)
	}
}

func TestLeaseJobEmptyQueue(t *testing.T) {
	q, mr := setup(t)
	id, err := q.LeaseJob(context.Background(), time.Minute)
	if err != nil || id != "" {
		t.Fatalf("lease on empty queue = %q, %v; want empty id and no error", id, err)
	}
	if mr.Exists(ProcessingKey) || mr.Exists(LeasesKey) {
		t.Fatal("empty lease must not create processing or lease entries")
	}
}

func TestLeaseJobStopsOnCancel(t *testing.T) {
	q, _ := setup(t)
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	start := time.Now()
	if _, err := q.LeaseJob(ctx, time.Minute); err == nil && time.Since(start) > time.Second {
		t.Fatal("lease ignored a cancelled context")
	}
}

// The crash-safety invariant: every job in processing has a lease, and every
// job is leased exactly once, even with many workers racing.
func TestLeaseJobAtomicUnderConcurrency(t *testing.T) {
	q, mr := setup(t)
	ctx := context.Background()
	const jobs, workers = 200, 16
	for i := 0; i < jobs; i++ {
		q.Enqueue(ctx, "job-"+strconv.Itoa(i))
	}
	var mu sync.Mutex
	seen := map[string]int{}
	var wg sync.WaitGroup
	for w := 0; w < workers; w++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for {
				id, err := q.LeaseJob(ctx, time.Minute)
				if err != nil {
					t.Error(err)
					return
				}
				if id == "" {
					return
				}
				mu.Lock()
				seen[id]++
				mu.Unlock()
			}
		}()
	}
	wg.Wait()
	if len(seen) != jobs {
		t.Fatalf("leased %d distinct jobs, want %d", len(seen), jobs)
	}
	for id, n := range seen {
		if n != 1 {
			t.Fatalf("job %s leased %d times", id, n)
		}
		if mr.HGet(LeasesKey, id) == "" {
			t.Fatalf("job %s is in processing without a lease", id)
		}
	}
	if l, _ := mr.List(ProcessingKey); len(l) != jobs {
		t.Fatalf("processing has %d jobs, want %d", len(l), jobs)
	}
}
