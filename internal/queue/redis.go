package queue

import (
	"context"
	"errors"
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

// Crash between BLMOVE and HSET leaves a job in processing with no lease.
func (q *Queue) LeaseJob(ctx context.Context, leaseDuration time.Duration) (string, error) {
	id, err := q.rdb.BLMove(ctx, PendingKey, ProcessingKey, "RIGHT", "LEFT", 2*time.Second).Result()
	if errors.Is(err, redis.Nil) {
		return "", nil
	}
	if err != nil {
		return "", err
	}
	expiry := strconv.FormatInt(time.Now().Add(leaseDuration).Unix(), 10)
	if err := q.rdb.HSet(ctx, LeasesKey, id, expiry).Err(); err != nil {
		return "", err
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
