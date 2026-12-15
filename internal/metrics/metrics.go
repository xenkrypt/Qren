// Package metrics is a tiny, dependency-free Prometheus text-format exporter.
//
// Counters and the duration histogram are lock-free atomics updated on the hot
// path. Gauges (queue depth, jobs by status) are not stored here: they are read
// from Redis and SQLite at scrape time so they can never drift.
package metrics

import (
	"fmt"
	"io"
	"math"
	"sort"
	"sync/atomic"
)

// Process outcomes recorded by the worker pool.
const (
	OutcomeCompleted    = "completed"
	OutcomeRetried      = "retried"
	OutcomeDeadLettered = "dead_lettered"
	OutcomeError        = "error" // store or queue failure; left for the lease reaper
)

var outcomes = []string{OutcomeCompleted, OutcomeRetried, OutcomeDeadLettered, OutcomeError}

// Handler-duration buckets in seconds, tuned for the ~30-50ms built-in handlers.
var durationBuckets = []float64{0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1, 2.5, 5, 10}

type Registry struct {
	submitted    atomic.Int64
	deduplicated atomic.Int64
	reclaimed    atomic.Int64
	processed    [4]atomic.Int64 // indexed like outcomes

	// Histogram: per-bucket (non-cumulative) counts plus an overflow slot.
	buckets  [12]atomic.Int64
	durCount atomic.Int64
	durSumNs atomic.Int64
}

// Default is the process-wide registry, like Prometheus' default registerer.
var Default = &Registry{}

func (r *Registry) JobSubmitted()    { r.submitted.Add(1) }
func (r *Registry) JobDeduplicated() { r.deduplicated.Add(1) }
func (r *Registry) LeaseReclaimed()  { r.reclaimed.Add(1) }

func (r *Registry) JobProcessed(outcome string) {
	for i, o := range outcomes {
		if o == outcome {
			r.processed[i].Add(1)
			return
		}
	}
}

// ObserveDuration records how long a job handler ran.
func (r *Registry) ObserveDuration(seconds float64) {
	i := sort.SearchFloat64s(durationBuckets, seconds) // first bucket with le >= seconds
	r.buckets[i].Add(1)
	r.durCount.Add(1)
	r.durSumNs.Add(int64(seconds * float64(1e9)))
}

// Gauges are values sampled at scrape time.
type Gauges struct {
	JobsByStatus  map[string]int
	QueueDepth    map[string]int64
	Workers       int
	UptimeSeconds float64
}

// Write renders the registry and gauges in Prometheus text exposition format.
func (r *Registry) Write(w io.Writer, g Gauges) {
	counter := func(name, help string, v int64) {
		fmt.Fprintf(w, "# HELP %s %s\n# TYPE %s counter\n%s %d\n", name, help, name, name, v)
	}
	counter("qren_jobs_submitted_total", "Jobs accepted by POST /jobs (excluding duplicates).", r.submitted.Load())
	counter("qren_jobs_deduplicated_total", "POST /jobs requests answered with an existing job via idempotency_key.", r.deduplicated.Load())
	counter("qren_lease_reclaims_total", "Expired worker leases re-queued by the reaper.", r.reclaimed.Load())

	fmt.Fprint(w, "# HELP qren_jobs_processed_total Job executions by outcome.\n# TYPE qren_jobs_processed_total counter\n")
	for i, o := range outcomes {
		fmt.Fprintf(w, "qren_jobs_processed_total{outcome=%q} %d\n", o, r.processed[i].Load())
	}

	fmt.Fprint(w, "# HELP qren_job_duration_seconds Time spent inside job handlers.\n# TYPE qren_job_duration_seconds histogram\n")
	var cum int64
	for i, le := range durationBuckets {
		cum += r.buckets[i].Load()
		fmt.Fprintf(w, "qren_job_duration_seconds_bucket{le=\"%g\"} %d\n", le, cum)
	}
	cum += r.buckets[len(durationBuckets)].Load()
	fmt.Fprintf(w, "qren_job_duration_seconds_bucket{le=\"+Inf\"} %d\n", cum)
	fmt.Fprintf(w, "qren_job_duration_seconds_sum %g\n", float64(r.durSumNs.Load())/1e9)
	fmt.Fprintf(w, "qren_job_duration_seconds_count %d\n", r.durCount.Load())

	fmt.Fprint(w, "# HELP qren_jobs Jobs currently in each status (from SQLite).\n# TYPE qren_jobs gauge\n")
	for _, k := range sortedKeys(g.JobsByStatus) {
		fmt.Fprintf(w, "qren_jobs{status=%q} %d\n", k, g.JobsByStatus[k])
	}
	fmt.Fprint(w, "# HELP qren_queue_depth Items in each Redis structure.\n# TYPE qren_queue_depth gauge\n")
	for _, k := range sortedKeys(g.QueueDepth) {
		fmt.Fprintf(w, "qren_queue_depth{queue=%q} %d\n", k, g.QueueDepth[k])
	}
	fmt.Fprintf(w, "# HELP qren_workers Configured worker goroutines.\n# TYPE qren_workers gauge\nqren_workers %d\n", g.Workers)
	fmt.Fprintf(w, "# HELP qren_uptime_seconds Seconds since the server started.\n# TYPE qren_uptime_seconds gauge\nqren_uptime_seconds %g\n", math.Floor(g.UptimeSeconds))
}

func sortedKeys[V any](m map[string]V) []string {
	keys := make([]string, 0, len(m))
	for k := range m {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	return keys
}
