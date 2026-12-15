package metrics

import (
	"strings"
	"testing"
)

func render(r *Registry, g Gauges) string {
	var sb strings.Builder
	r.Write(&sb, g)
	return sb.String()
}

func TestWriteCountersAndGauges(t *testing.T) {
	r := &Registry{}
	r.JobSubmitted()
	r.JobSubmitted()
	r.JobDeduplicated()
	r.LeaseReclaimed()
	r.JobProcessed(OutcomeCompleted)
	r.JobProcessed(OutcomeDeadLettered)
	r.JobProcessed("bogus") // ignored, must not panic
	out := render(r, Gauges{
		JobsByStatus: map[string]int{"PENDING": 3, "COMPLETED": 7},
		QueueDepth:   map[string]int64{"qren:pending": 3},
		Workers:      4, UptimeSeconds: 12.9,
	})
	for _, want := range []string{
		"qren_jobs_submitted_total 2\n",
		"qren_jobs_deduplicated_total 1\n",
		"qren_lease_reclaims_total 1\n",
		`qren_jobs_processed_total{outcome="completed"} 1`,
		`qren_jobs_processed_total{outcome="dead_lettered"} 1`,
		`qren_jobs{status="PENDING"} 3`,
		`qren_queue_depth{queue="qren:pending"} 3`,
		"qren_workers 4\n",
		"qren_uptime_seconds 12\n",
		"# TYPE qren_job_duration_seconds histogram",
	} {
		if !strings.Contains(out, want) {
			t.Errorf("output missing %q\n%s", want, out)
		}
	}
}

func TestHistogramIsCumulative(t *testing.T) {
	r := &Registry{}
	r.ObserveDuration(0.004) // le=0.005
	r.ObserveDuration(0.03)  // le=0.05
	r.ObserveDuration(60)    // overflow, only +Inf
	out := render(r, Gauges{})
	for _, want := range []string{
		`qren_job_duration_seconds_bucket{le="0.005"} 1`,
		`qren_job_duration_seconds_bucket{le="0.05"} 2`,
		`qren_job_duration_seconds_bucket{le="10"} 2`,
		`qren_job_duration_seconds_bucket{le="+Inf"} 3`,
		"qren_job_duration_seconds_count 3\n",
	} {
		if !strings.Contains(out, want) {
			t.Errorf("output missing %q\n%s", want, out)
		}
	}
}
