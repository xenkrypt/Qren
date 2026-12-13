package worker

import (
	"context"
	"errors"
	"fmt"
	"log"
	"sync"
	"time"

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
			// No ack: the reaper re-queues it after the lease expires.
			log.Printf("job %s: %v (left for lease reaper)", id, err)
			continue
		}
		if err := p.queue.AckJob(jobCtx, id); err != nil {
			log.Printf("job %s: ack: %v", id, err)
		}
	}
}

// Returns an error only for store failures; handler errors become DEAD_LETTER.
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
	status, lastErr := model.StatusCompleted, ""
	if h, ok := p.handlers[job.Type]; !ok {
		status, lastErr = model.StatusDeadLetter, fmt.Sprintf("no handler for type %q", job.Type)
	} else if err := h(ctx, job); err != nil {
		status, lastErr = model.StatusDeadLetter, err.Error()
	}
	if err := p.store.UpdateJobStatus(ctx, id, status, attempts, lastErr); err != nil {
		return fmt.Errorf("mark %s: %w", status, err)
	}
	return nil
}
