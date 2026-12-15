package worker

import (
	"context"
	"errors"
	"fmt"
	"log"
	"sync"
	"time"

	"github.com/xenkrypt/qren/internal/metrics"
	"github.com/xenkrypt/qren/internal/model"
	"github.com/xenkrypt/qren/internal/queue"
	"github.com/xenkrypt/qren/internal/store"
)

type Pool struct {
	store        *store.Store
	queue        *queue.Queue
	handlers     map[string]Handler
	count        int
	leaseTimeout time.Duration
	wg           sync.WaitGroup
}

func NewPool(s *store.Store, q *queue.Queue, handlers map[string]Handler, count int, leaseTimeout time.Duration) *Pool {
	if count < 1 {
		count = 1
	}
	return &Pool{store: s, queue: q, handlers: handlers, count: count, leaseTimeout: leaseTimeout}
}

// BackoffDelay returns 2s, 4s, 8s, ... for attempts 1, 2, 3, ...
func BackoffDelay(attempt int) time.Duration {
	attempt = min(max(attempt, 0), 30)
	return time.Duration(1<<attempt) * time.Second
}

func (p *Pool) Start(ctx context.Context) {
	for i := 0; i < p.count; i++ {
		p.wg.Add(1)
		go p.run(ctx)
	}
}

func (p *Pool) Wait() { p.wg.Wait() }

func (p *Pool) run(ctx context.Context) {
	defer p.wg.Done()
	for ctx.Err() == nil {
		id, err := p.queue.LeaseJob(ctx, p.leaseTimeout)
		if err != nil {
			if ctx.Err() != nil {
				return
			}
			log.Printf("lease: %v", err)
			time.Sleep(time.Second)
			continue
		}
		if id == "" {
			continue
		}
		// Detached so in-flight jobs finish during shutdown.
		jobCtx := context.WithoutCancel(ctx)
		if err := p.process(jobCtx, id); err != nil {
			metrics.Default.JobProcessed(metrics.OutcomeError)
			// No ack: the reaper re-queues it after the lease expires.
			log.Printf("job %s: %v (left for lease reaper)", id, err)
			continue
		}
		if err := p.queue.AckJob(jobCtx, id); err != nil {
			log.Printf("job %s: ack: %v", id, err)
		}
	}
}

// Returns an error only for store/queue failures; handler failures are retried or dead-lettered.
func (p *Pool) process(ctx context.Context, id string) error {
	job, err := p.store.GetJob(ctx, id)
	if errors.Is(err, store.ErrNotFound) {
		log.Printf("job %s: not in store, dropping", id)
		return nil
	}
	if err != nil {
		return fmt.Errorf("load: %w", err)
	}
	attempts := job.Attempts + 1
	if err := p.store.UpdateJobStatus(ctx, id, model.StatusProcessing, attempts, ""); err != nil {
		return fmt.Errorf("mark processing: %w", err)
	}
	h, ok := p.handlers[job.Type]
	if !ok {
		return p.deadLetter(ctx, job, attempts, fmt.Sprintf("no handler for type %q", job.Type))
	}
	start := time.Now()
	err = h(ctx, job)
	metrics.Default.ObserveDuration(time.Since(start).Seconds())
	if err != nil {
		return p.fail(ctx, job, attempts, err.Error())
	}
	if err := p.store.UpdateJobStatus(ctx, id, model.StatusCompleted, attempts, ""); err != nil {
		return err
	}
	metrics.Default.JobProcessed(metrics.OutcomeCompleted)
	return nil
}

// fail retries with backoff until MaxAttempts is reached, then dead-letters.
func (p *Pool) fail(ctx context.Context, job *model.Job, attempts int, msg string) error {
	if attempts >= job.MaxAttempts {
		return p.deadLetter(ctx, job, attempts, msg)
	}
	if err := p.store.UpdateJobStatus(ctx, job.ID, model.StatusRetrying, attempts, msg); err != nil {
		return err
	}
	if err := p.queue.ScheduleRetry(ctx, job.ID, BackoffDelay(attempts)); err != nil {
		return err
	}
	metrics.Default.JobProcessed(metrics.OutcomeRetried)
	return nil
}

func (p *Pool) deadLetter(ctx context.Context, job *model.Job, attempts int, msg string) error {
	if err := p.store.UpdateJobStatus(ctx, job.ID, model.StatusDeadLetter, attempts, msg); err != nil {
		return err
	}
	if err := p.queue.MoveToDLQ(ctx, job.ID); err != nil {
		return err
	}
	metrics.Default.JobProcessed(metrics.OutcomeDeadLettered)
	return nil
}
