package queue

import (
	"context"
	"log/slog"
	"strconv"
	"time"

	"github.com/redis/go-redis/v9"
)

// ZREM + LPUSH in one step: only the instance that wins the ZREM enqueues the job.
var promoteScript = redis.NewScript(`
if redis.call('ZREM', KEYS[1], ARGV[1]) == 1 then
	redis.call('LPUSH', KEYS[2], ARGV[1])
	return 1
end
return 0`)

type Scheduler struct {
	q        *Queue
	interval time.Duration
	onDue    func(ctx context.Context, jobID string) error
}

// onDue (optional) runs after a due job is moved back to pending.
func NewScheduler(q *Queue, onDue func(ctx context.Context, jobID string) error) *Scheduler {
	return &Scheduler{q: q, interval: 500 * time.Millisecond, onDue: onDue}
}

func (s *Scheduler) Start(ctx context.Context) {
	t := time.NewTicker(s.interval)
	defer t.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-t.C:
			if err := s.promoteDue(ctx); err != nil && ctx.Err() == nil {
				slog.Error("delayed scheduler", "err", err)
			}
		}
	}
}

func (s *Scheduler) promoteDue(ctx context.Context) error {
	ids, err := s.q.rdb.ZRangeByScore(ctx, DelayedKey, &redis.ZRangeBy{
		Min: "-inf", Max: strconv.FormatInt(time.Now().Unix(), 10), Count: 100,
	}).Result()
	if err != nil {
		return err
	}
	for _, id := range ids {
		moved, err := promoteScript.Run(ctx, s.q.rdb, []string{DelayedKey, PendingKey}, id).Int()
		if err != nil {
			return err
		}
		if moved == 0 || s.onDue == nil {
			continue
		}
		if err := s.onDue(ctx, id); err != nil {
			slog.Error("delayed scheduler: callback", "job_id", id, "err", err)
		}
	}
	return nil
}
