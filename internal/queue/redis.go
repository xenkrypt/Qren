package queue

import (
	"context"
	"errors"
	"fmt"
	"strconv"
	"time"

	"github.com/redis/go-redis/v9"
)

const (
	PendingKey    = "qren:pending"
	ProcessingKey = "qren:processing"
	DelayedKey    = "qren:delayed"
	DLQKey        = "qren:dlq"
	LeasesKey     = "qren:leases"
)

type Queue struct{ rdb *redis.Client }

func New(rdb *redis.Client) *Queue { return &Queue{rdb: rdb} }

func (q *Queue) Enqueue(ctx context.Context, jobID string) error {
	return q.rdb.LPush(ctx, PendingKey, jobID).Err()
}

// leaseScript moves a job from pending to processing and records its lease in
// one atomic step. Redis runs a script without interleaving other commands, so a
// job can never be in qren:processing without a lease entry: the reaper, which
// only scans leases, would otherwise never find it.
var leaseScript = redis.NewScript(`
local id = redis.call('LMOVE', KEYS[1], KEYS[2], 'RIGHT', 'LEFT')
if not id then return false end
redis.call('HSET', KEYS[3], id, ARGV[1])
return id`)

// leasePollInterval is how long LeaseJob waits before returning "" on an empty
// queue. Lua scripts cannot block, so idle workers poll instead of using BLMOVE.
const leasePollInterval = 50 * time.Millisecond

// LeaseJob atomically claims the oldest pending job and stamps a lease expiry.
// It returns "" if no job was available.
func (q *Queue) LeaseJob(ctx context.Context, leaseDuration time.Duration) (string, error) {
	expiry := strconv.FormatInt(time.Now().Add(leaseDuration).Unix(), 10)
	res, err := leaseScript.Run(ctx, q.rdb, []string{PendingKey, ProcessingKey, LeasesKey}, expiry).Result()
	if errors.Is(err, redis.Nil) {
		select {
		case <-ctx.Done():
		case <-time.After(leasePollInterval):
		}
		return "", nil
	}
	if err != nil {
		return "", err
	}
	id, ok := res.(string)
	if !ok {
		return "", fmt.Errorf("lease: unexpected script result %T", res)
	}
	return id, nil
}

func (q *Queue) AckJob(ctx context.Context, jobID string) error {
	_, err := q.rdb.TxPipelined(ctx, func(p redis.Pipeliner) error {
		p.LRem(ctx, ProcessingKey, 1, jobID)
		p.HDel(ctx, LeasesKey, jobID)
		return nil
	})
	return err
}

func (q *Queue) QueueLengths(ctx context.Context) (map[string]int64, error) {
	pipe := q.rdb.Pipeline()
	pending := pipe.LLen(ctx, PendingKey)
	processing := pipe.LLen(ctx, ProcessingKey)
	delayed := pipe.ZCard(ctx, DelayedKey)
	dlq := pipe.LLen(ctx, DLQKey)
	if _, err := pipe.Exec(ctx); err != nil {
		return nil, err
	}
	return map[string]int64{
		PendingKey:    pending.Val(),
		ProcessingKey: processing.Val(),
		DelayedKey:    delayed.Val(),
		DLQKey:        dlq.Val(),
	}, nil
}

func (q *Queue) ScheduleRetry(ctx context.Context, jobID string, delay time.Duration) error {
	return q.rdb.ZAdd(ctx, DelayedKey, redis.Z{Score: float64(time.Now().Add(delay).Unix()), Member: jobID}).Err()
}

func (q *Queue) MoveToDLQ(ctx context.Context, jobID string) error {
	return q.rdb.LPush(ctx, DLQKey, jobID).Err()
}

func (q *Queue) RequeueFromDLQ(ctx context.Context, jobID string) error {
	_, err := q.rdb.TxPipelined(ctx, func(p redis.Pipeliner) error {
		p.LRem(ctx, DLQKey, 1, jobID)
		p.LPush(ctx, PendingKey, jobID)
		return nil
	})
	return err
}
