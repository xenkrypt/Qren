package queue

import (
	"context"
	"log/slog"
	"strconv"
	"time"

	"github.com/redis/go-redis/v9"
	"github.com/xenkrypt/qren/internal/metrics"
)

// Lua keeps reclaim atomic: skip if the lease was acked or renewed since HGETALL.
var reclaimScript = redis.NewScript(`
if redis.call('HGET', KEYS[1], ARGV[1]) ~= ARGV[2] then return 0 end
redis.call('LREM', KEYS[2], 1, ARGV[1])
redis.call('HDEL', KEYS[1], ARGV[1])
redis.call('LPUSH', KEYS[3], ARGV[1])
return 1`)

type Reaper struct {
	q         *Queue
	interval  time.Duration
	onReclaim func(ctx context.Context, jobID string) error
}

func NewReaper(q *Queue, onReclaim func(ctx context.Context, jobID string) error) *Reaper {
	return &Reaper{q: q, interval: 3 * time.Second, onReclaim: onReclaim}
}

func (r *Reaper) Start(ctx context.Context) {
	t := time.NewTicker(r.interval)
	defer t.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-t.C:
			if err := r.reapOnce(ctx); err != nil && ctx.Err() == nil {
				slog.Error("lease reaper", "err", err)
			}
		}
	}
}

func (r *Reaper) reapOnce(ctx context.Context) error {
	leases, err := r.q.rdb.HGetAll(ctx, LeasesKey).Result()
	if err != nil {
		return err
	}
	now := time.Now().Unix()
	for id, raw := range leases {
		expiry, err := strconv.ParseInt(raw, 10, 64)
		if err != nil {
			slog.Error("lease reaper: bad expiry", "job_id", id, "value", raw)
			continue
		}
		if expiry >= now {
			continue
		}
		moved, err := reclaimScript.Run(ctx, r.q.rdb, []string{LeasesKey, ProcessingKey, PendingKey}, id, raw).Int()
		if err != nil {
			return err
		}
		if moved == 0 {
			continue
		}
		metrics.Default.LeaseReclaimed()
		slog.Warn("reclaimed expired lease", "job_id", id, "expired_at", time.Unix(expiry, 0).UTC())
		if r.onReclaim != nil {
			if err := r.onReclaim(ctx, id); err != nil {
				slog.Error("lease reaper: reclaim callback", "job_id", id, "err", err)
			}
		}
	}
	return nil
}
