package queue

import (
	"context"
	"strconv"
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
