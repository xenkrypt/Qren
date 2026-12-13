package queue

import (
	"context"
	"errors"
	"time"

	"github.com/redis/go-redis/v9"
)

const (
	PendingKey    = "qren:pending"
	ProcessingKey = "qren:processing"
	DelayedKey    = "qren:delayed"
	DLQKey        = "qren:dlq"
)

type Queue struct{ rdb *redis.Client }

func New(rdb *redis.Client) *Queue { return &Queue{rdb: rdb} }

func (q *Queue) Enqueue(ctx context.Context, jobID string) error {
	return q.rdb.LPush(ctx, PendingKey, jobID).Err()
}

// Dequeue blocks up to 2s; it returns "" with a nil error on timeout.
func (q *Queue) Dequeue(ctx context.Context) (string, error) {
	res, err := q.rdb.BRPop(ctx, 2*time.Second, PendingKey).Result()
	if errors.Is(err, redis.Nil) {
		return "", nil
	}
	if err != nil {
		return "", err
	}
	return res[1], nil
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
