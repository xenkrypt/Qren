package api

import (
	"net/http"

	"github.com/xenkrypt/qren/internal/queue"
	"github.com/xenkrypt/qren/internal/store"
)

type Server struct {
	store *store.Store
	queue *queue.Queue
}

func NewRouter(s *store.Store, q *queue.Queue) http.Handler {
	srv := &Server{store: s, queue: q}
	mux := http.NewServeMux()
	mux.HandleFunc("POST /jobs", srv.createJob)
	mux.HandleFunc("GET /jobs/{id}", srv.getJob)
	mux.HandleFunc("POST /jobs/{id}/retry", srv.retryJob)
	mux.HandleFunc("GET /jobs", srv.listJobs)
	mux.HandleFunc("GET /stats", srv.stats)
	return mux
}
