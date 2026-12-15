package api

import (
	"encoding/json"
	"errors"
	"log"
	"net/http"
	"strconv"
	"time"

	"github.com/google/uuid"
	"github.com/xenkrypt/qren/internal/metrics"
	"github.com/xenkrypt/qren/internal/model"
	"github.com/xenkrypt/qren/internal/store"
	"github.com/xenkrypt/qren/web"
)

const (
	defaultMaxAttempts = 3
	maxListLimit       = 500
)

func writeJSON(w http.ResponseWriter, code int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(code)
	if err := json.NewEncoder(w).Encode(v); err != nil {
		log.Printf("write response: %v", err)
	}
}

func writeError(w http.ResponseWriter, code int, msg string) {
	writeJSON(w, code, map[string]string{"error": msg})
}

func (s *Server) createJob(w http.ResponseWriter, r *http.Request) {
	var req model.CreateJobRequest
	if err := json.NewDecoder(http.MaxBytesReader(w, r.Body, 1<<20)).Decode(&req); err != nil {
		writeError(w, http.StatusBadRequest, "invalid JSON body")
		return
	}
	if req.Type == "" {
		writeError(w, http.StatusBadRequest, "type is required")
		return
	}
	if req.MaxAttempts < 0 {
		writeError(w, http.StatusBadRequest, "max_attempts must be >= 0")
		return
	}
	if req.MaxAttempts == 0 {
		req.MaxAttempts = defaultMaxAttempts
	}
	if len(req.Payload) == 0 || string(req.Payload) == "null" {
		req.Payload = json.RawMessage(`{}`)
	}
	job := &model.Job{
		ID: uuid.NewString(), Type: req.Type, Payload: req.Payload, Status: model.StatusPending,
		MaxAttempts: req.MaxAttempts, IdempotencyKey: req.IdempotencyKey,
	}
	job, created, err := s.store.CreateJob(r.Context(), job)
	if err != nil {
		log.Printf("create job: %v", err)
		writeError(w, http.StatusInternalServerError, "failed to create job")
		return
	}
	if !created {
		metrics.Default.JobDeduplicated()
		writeJSON(w, http.StatusOK, job)
		return
	}
	if err := s.queue.Enqueue(r.Context(), job.ID); err != nil {
		log.Printf("enqueue %s: %v", job.ID, err)
		// Avoid a PENDING job that was never queued.
		_ = s.store.UpdateJobStatus(r.Context(), job.ID, model.StatusDeadLetter, 0, "enqueue failed: "+err.Error())
		writeError(w, http.StatusServiceUnavailable, "failed to enqueue job")
		return
	}
	metrics.Default.JobSubmitted()
	writeJSON(w, http.StatusAccepted, job)
}

func (s *Server) getJob(w http.ResponseWriter, r *http.Request) {
	job, err := s.store.GetJob(r.Context(), r.PathValue("id"))
	if errors.Is(err, store.ErrNotFound) {
		writeError(w, http.StatusNotFound, "job not found")
		return
	}
	if err != nil {
		log.Printf("get job: %v", err)
		writeError(w, http.StatusInternalServerError, "failed to get job")
		return
	}
	writeJSON(w, http.StatusOK, job)
}

func (s *Server) listJobs(w http.ResponseWriter, r *http.Request) {
	status := r.URL.Query().Get("status")
	if status != "" && !model.ValidStatus(status) {
		writeError(w, http.StatusBadRequest, "invalid status")
		return
	}
	limit := 50
	if v := r.URL.Query().Get("limit"); v != "" {
		n, err := strconv.Atoi(v)
		if err != nil || n < 1 {
			writeError(w, http.StatusBadRequest, "limit must be a positive integer")
			return
		}
		limit = min(n, maxListLimit)
	}
	jobs, err := s.store.ListJobs(r.Context(), status, limit)
	if err != nil {
		log.Printf("list jobs: %v", err)
		writeError(w, http.StatusInternalServerError, "failed to list jobs")
		return
	}
	writeJSON(w, http.StatusOK, jobs)
}

func (s *Server) stats(w http.ResponseWriter, r *http.Request) {
	counts, err := s.store.GetStatusCounts(r.Context())
	if err != nil {
		log.Printf("status counts: %v", err)
		writeError(w, http.StatusInternalServerError, "failed to get stats")
		return
	}
	lengths, err := s.queue.QueueLengths(r.Context())
	if err != nil {
		log.Printf("queue lengths: %v", err)
		writeError(w, http.StatusInternalServerError, "failed to get stats")
		return
	}
	writeJSON(w, http.StatusOK, model.StatsResponse{
		Jobs: counts, Queues: lengths, Workers: s.workers, UptimeSeconds: int64(time.Since(s.started).Seconds()),
	})
}

// metrics serves Prometheus text format. Gauges are sampled live from SQLite
// and Redis; counters come from the in-process registry.
func (s *Server) metrics(w http.ResponseWriter, r *http.Request) {
	counts, err := s.store.GetStatusCounts(r.Context())
	if err != nil {
		log.Printf("metrics: status counts: %v", err)
		writeError(w, http.StatusInternalServerError, "failed to collect metrics")
		return
	}
	lengths, err := s.queue.QueueLengths(r.Context())
	if err != nil {
		log.Printf("metrics: queue lengths: %v", err)
		writeError(w, http.StatusInternalServerError, "failed to collect metrics")
		return
	}
	w.Header().Set("Content-Type", "text/plain; version=0.0.4; charset=utf-8")
	metrics.Default.Write(w, metrics.Gauges{
		JobsByStatus: counts, QueueDepth: lengths, Workers: s.workers, UptimeSeconds: time.Since(s.started).Seconds(),
	})
}

func (s *Server) retryJob(w http.ResponseWriter, r *http.Request) {
	ctx, id := r.Context(), r.PathValue("id")
	job, err := s.store.GetJob(ctx, id)
	if errors.Is(err, store.ErrNotFound) {
		writeError(w, http.StatusNotFound, "job not found")
		return
	}
	if err != nil {
		log.Printf("retry %s: get: %v", id, err)
		writeError(w, http.StatusInternalServerError, "failed to get job")
		return
	}
	if job.Status != model.StatusDeadLetter {
		writeError(w, http.StatusConflict, "only DEAD_LETTER jobs can be retried, job is "+job.Status)
		return
	}
	if err := s.store.UpdateJobStatus(ctx, id, model.StatusPending, 0, ""); err != nil {
		log.Printf("retry %s: update: %v", id, err)
		writeError(w, http.StatusInternalServerError, "failed to reset job")
		return
	}
	if err := s.queue.RequeueFromDLQ(ctx, id); err != nil {
		log.Printf("retry %s: requeue: %v", id, err)
		_ = s.store.UpdateJobStatus(ctx, id, model.StatusDeadLetter, job.Attempts, job.LastError)
		writeError(w, http.StatusServiceUnavailable, "failed to requeue job")
		return
	}
	job, err = s.store.GetJob(ctx, id)
	if err != nil {
		log.Printf("retry %s: reload: %v", id, err)
		writeError(w, http.StatusInternalServerError, "job requeued but could not be reloaded")
		return
	}
	writeJSON(w, http.StatusOK, job)
}

func (s *Server) index(w http.ResponseWriter, _ *http.Request) {
	w.Header().Set("Content-Type", "text/html; charset=utf-8")
	_, _ = w.Write(web.Index)
}
