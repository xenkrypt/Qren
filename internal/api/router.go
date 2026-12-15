package api

import (
	"net/http"
	"time"

	"github.com/xenkrypt/qren/internal/queue"
	"github.com/xenkrypt/qren/internal/store"
)

type Server struct {
	store   *store.Store
	queue   *queue.Queue
	workers int
	started time.Time
}

func NewRouter(s *store.Store, q *queue.Queue, workers int) http.Handler {
	srv := &Server{store: s, queue: q, workers: workers, started: time.Now()}
	mux := http.NewServeMux()
	mux.HandleFunc("GET /{$}", srv.index)
	mux.HandleFunc("POST /jobs", srv.createJob)
	mux.HandleFunc("GET /jobs/{id}", srv.getJob)
	mux.HandleFunc("POST /jobs/{id}/retry", srv.retryJob)
	mux.HandleFunc("GET /jobs", srv.listJobs)
	mux.HandleFunc("GET /stats", srv.stats)
	mux.HandleFunc("GET /metrics", srv.metrics)
	return mux
}
