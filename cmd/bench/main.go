package main

import (
	"bytes"
	"encoding/json"
	"flag"
	"fmt"
	"io"
	"math"
	"net/http"
	"os"
	"sort"
	"sync"
	"sync/atomic"
	"time"

	"github.com/google/uuid"
	"github.com/xenkrypt/qren/internal/model"
)

type client struct {
	http *http.Client
	url  string
}

func main() {
	url := flag.String("url", "http://localhost:8080", "Qren base URL")
	jobs := flag.Int("jobs", 2000, "number of jobs to submit")
	conc := flag.Int("concurrency", 50, "concurrent submitters")
	typ := flag.String("type", "send_email", "job type to submit")
	timeout := flag.Duration("timeout", 2*time.Minute, "max time to wait for the queue to drain")
	flag.Parse()
	if *jobs < 1 || *conc < 1 {
		fatalf("-jobs and -concurrency must be at least 1")
	}
	c := &client{url: *url, http: &http.Client{
		Timeout:   15 * time.Second,
		Transport: &http.Transport{MaxIdleConnsPerHost: *conc},
	}}

	base, err := c.stats()
	if err != nil {
		fatalf("cannot reach %s: %v", *url, err)
	}
	baseDone := base.Jobs[model.StatusCompleted] + base.Jobs[model.StatusDeadLetter]

	// Each goroutine writes distinct slice indexes, so no lock is needed; -1 marks a failed request.
	latencies := make([]time.Duration, *jobs)
	var failed atomic.Int64
	idx := make(chan int)
	var wg sync.WaitGroup
	start := time.Now()
	for w := 0; w < *conc; w++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for i := range idx {
				body := fmt.Sprintf(`{"type":%q,"payload":{"n":%d}}`, *typ, i)
				d, status, _, err := c.post(body)
				if err != nil || status != http.StatusAccepted {
					latencies[i] = -1
					failed.Add(1)
					continue
				}
				latencies[i] = d
			}
		}()
	}
	for i := 0; i < *jobs; i++ {
		idx <- i
	}
	close(idx)
	wg.Wait()
	ingestTime := time.Since(start)

	ok := latencies[:0]
	for _, d := range latencies {
		if d >= 0 {
			ok = append(ok, d)
		}
	}
	accepted := len(ok)
	if accepted == 0 {
		fatalf("all %d requests failed", *jobs)
	}

	done, drained := waitForDrain(c, baseDone+accepted, *timeout)
	totalTime := time.Since(start)
	finished := done - baseDone

	sort.Slice(ok, func(i, j int) bool { return ok[i] < ok[j] })
	row := func(k, v string) { fmt.Printf("  %-26s %s\n", k, v) }
	fmt.Println("Qren benchmark")
	row("Target", *url)
	row("Total Jobs", fmt.Sprintf("%d submitted, %d accepted, %d failed", *jobs, accepted, failed.Load()))
	row("Concurrency", fmt.Sprint(*conc))
	row("Ingestion Throughput", fmt.Sprintf("%.0f req/s", float64(accepted)/ingestTime.Seconds()))
	row("Worker Drain Throughput", fmt.Sprintf("%.0f jobs/s", float64(finished)/totalTime.Seconds()))
	if !drained {
		row("Drain", fmt.Sprintf("TIMED OUT after %s with %d of %d jobs finished", *timeout, finished, accepted))
	}
	fmt.Println("  Ingestion Latency")
	for _, p := range []struct {
		name string
		pct  float64
	}{{"p50", 50}, {"p95", 95}, {"p99", 99}} {
		row("  "+p.name, ms(percentile(ok, p.pct)))
	}
	row("  max", ms(ok[len(ok)-1]))

	pass, detail := c.idempotencyCheck(20)
	result := "PASS"
	if !pass {
		result = "FAIL"
	}
	fmt.Printf("\nIdempotency Check: %s (%s)\n", result, detail)
	if !pass || !drained {
		os.Exit(1)
	}
}

// percentile uses nearest-rank: the smallest value with at least p% of samples at or below it.
func percentile(sorted []time.Duration, p float64) time.Duration {
	rank := int(math.Ceil(p / 100 * float64(len(sorted))))
	return sorted[min(max(rank, 1), len(sorted))-1]
}

func ms(d time.Duration) string { return fmt.Sprintf("%.2f ms", float64(d)/float64(time.Millisecond)) }

func waitForDrain(c *client, target int, timeout time.Duration) (done int, drained bool) {
	deadline := time.Now().Add(timeout)
	t := time.NewTicker(100 * time.Millisecond)
	defer t.Stop()
	for {
		if st, err := c.stats(); err == nil {
			done = st.Jobs[model.StatusCompleted] + st.Jobs[model.StatusDeadLetter]
			if done >= target {
				return done, true
			}
		}
		if time.Now().After(deadline) {
			return done, false
		}
		<-t.C
	}
}

// idempotencyCheck sends n concurrent requests with one key: exactly one must be created, all must agree on the job id.
func (c *client) idempotencyCheck(n int) (bool, string) {
	key := uuid.NewString()
	body := fmt.Sprintf(`{"type":"send_email","payload":{},"idempotency_key":%q}`, key)
	type result struct {
		status int
		id     string
		err    error
	}
	results := make([]result, n)
	var wg sync.WaitGroup
	for i := range results {
		wg.Add(1)
		go func() {
			defer wg.Done()
			_, status, id, err := c.post(body)
			results[i] = result{status, id, err}
		}()
	}
	wg.Wait()
	created, deduped := 0, 0
	for _, r := range results {
		switch {
		case r.err != nil:
			return false, r.err.Error()
		case r.id != results[0].id:
			return false, "requests returned different job ids"
		case r.status == http.StatusAccepted:
			created++
		case r.status == http.StatusOK:
			deduped++
		}
	}
	detail := fmt.Sprintf("%d created, %d deduplicated", created, deduped)
	return created == 1 && deduped == n-1, detail
}

func (c *client) post(body string) (time.Duration, int, string, error) {
	start := time.Now()
	resp, err := c.http.Post(c.url+"/jobs", "application/json", bytes.NewReader([]byte(body)))
	if err != nil {
		return 0, 0, "", err
	}
	defer resp.Body.Close()
	raw, err := io.ReadAll(resp.Body)
	d := time.Since(start)
	if err != nil {
		return 0, 0, "", err
	}
	var job model.Job
	_ = json.Unmarshal(raw, &job)
	return d, resp.StatusCode, job.ID, nil
}

func (c *client) stats() (*model.StatsResponse, error) {
	resp, err := c.http.Get(c.url + "/stats")
	if err != nil {
		return nil, err
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return nil, fmt.Errorf("GET /stats: %s", resp.Status)
	}
	var st model.StatsResponse
	return &st, json.NewDecoder(resp.Body).Decode(&st)
}

func fatalf(format string, args ...any) {
	fmt.Fprintf(os.Stderr, "bench: "+format+"\n", args...)
	os.Exit(1)
}
