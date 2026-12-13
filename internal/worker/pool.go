package worker

import (
	"context"
	"fmt"
	"log"
	"sync"
	"time"

	"github.com/xenkrypt/qren/internal/model"
	"github.com/xenkrypt/qren/internal/queue"
	"github.com/xenkrypt/qren/internal/store"
)

type Pool struct {
	store    *store.Store
	queue    *queue.Queue
	handlers map[string]Handler
	count    int
	wg       sync.WaitGroup
}

func NewPool(s *store.Store, q *queue.Queue, handlers map[string]Handler, count int) *Pool {
	if count < 1 {
		count = 1
	}
	return &Pool{store: s, queue: q, handlers: handlers, count: count}
}

// Start launches the workers; they stop pulling new jobs once ctx is cancelled.
func (p *Pool) Start(ctx context.Context) {
	for i := 0; i < p.count; i++ {
		p.wg.Add(1)
		go p.run(ctx)
	}
}

// Wait blocks until every worker has finished its in-flight job and exited.
func (p *Pool) Wait() { p.wg.Wait() }

func (p *Pool) run(ctx context.Context) {
	defer p.wg.Done()
	for ctx.Err() == nil {
		id, err := p.queue.Dequeue(ctx)
		if err != nil {
			if ctx.Err() != nil {
				return
			}
			log.Printf("dequeue: %v", err)
			time.Sleep(time.Second)
			continue
		}
		if id == "" {
			continue
		}
		// Detached from ctx so a claimed job finishes during shutdown.
		p.process(context.WithoutCancel(ctx), id)
	}
}

func (p *Pool) process(ctx context.Context, id string) {
	job, err := p.store.GetJob(ctx, id)
	if err != nil {
		log.Printf("job %s: load: %v", id, err)
		return
	}
	attempts := job.Attempts + 1
	if err := p.store.UpdateJobStatus(ctx, id, model.StatusProcessing, attempts, ""); err != nil {
		log.Printf("job %s: mark processing: %v", id, err)
		return
	}
	status, lastErr := model.StatusCompleted, ""
	if h, ok := p.handlers[job.Type]; !ok {
		status, lastErr = model.StatusDeadLetter, fmt.Sprintf("no handler for type %q", job.Type)
	} else if err := h(ctx, job); err != nil {
		status, lastErr = model.StatusDeadLetter, err.Error()
	}
	if err := p.store.UpdateJobStatus(ctx, id, status, attempts, lastErr); err != nil {
		log.Printf("job %s: mark %s: %v", id, status, err)
	}
}
