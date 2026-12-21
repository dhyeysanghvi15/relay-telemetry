package stream

import (
	"bytes"
	"context"
	"fmt"
	"net/http"
	"sync"
	"sync/atomic"
	"time"
)

// Batch timing covers one poll result from decode through successful commit.
// No event content, run IDs or other unbounded labels are exported.
var bucketLimits = [...]float64{0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1, 2.5, 5, 10, 30, 60}

type metrics struct {
	sinkUp             atomic.Int64
	retries            atomic.Uint64
	mu                 sync.Mutex
	good, bad, batches int64
	elapsed            time.Duration
	last               int64
	buckets            [len(bucketLimits)]uint64
}

func (m *metrics) setSink(up bool) {
	if up {
		m.sinkUp.Store(1)
	} else {
		m.sinkUp.Store(0)
	}
}

func (m *metrics) committed(b *batch, t time.Duration) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.good += int64(b.good)
	m.bad += int64(b.bad)
	m.batches++
	m.last = time.Now().Unix()
	m.elapsed += t
	for i, limit := range bucketLimits {
		if t.Seconds() <= limit {
			m.buckets[i]++
		}
	}
}

func (m *metrics) scrape(w http.ResponseWriter, _ *http.Request) {
	w.Header().Set("Content-Type", "text/plain; version=0.0.4; charset=utf-8")
	// Assemble a consistent snapshot. A slow scrape must not block commits.
	var buf bytes.Buffer
	m.mu.Lock()
	fmt.Fprintf(&buf, `# HELP relay_records_total Kafka deliveries in committed batches, including duplicates.
# TYPE relay_records_total counter
relay_records_total{outcome="accepted"} %d
relay_records_total{outcome="quarantined"} %d
# HELP relay_retries_total Batch write retries attempted after ClickHouse failures.
# TYPE relay_retries_total counter
relay_retries_total %d
# HELP relay_committed_batches_total Batches committed to Kafka after storage success.
# TYPE relay_committed_batches_total counter
relay_committed_batches_total %d
# HELP relay_last_commit_timestamp_seconds Unix time of last offset commit, or zero before the first commit.
# TYPE relay_last_commit_timestamp_seconds gauge
relay_last_commit_timestamp_seconds %d
# HELP relay_sink_up Last ClickHouse operation or readiness probe succeeded.
# TYPE relay_sink_up gauge
relay_sink_up %d
# HELP relay_batch_duration_seconds Duration from batch decoding to successful offset commit.
# TYPE relay_batch_duration_seconds histogram
`, m.good, m.bad, m.retries.Load(), m.batches, m.last, m.sinkUp.Load())
	for i, le := range bucketLimits {
		fmt.Fprintf(&buf, "relay_batch_duration_seconds_bucket{le=\"%g\"} %d\n", le, m.buckets[i])
	}
	fmt.Fprintf(&buf, "relay_batch_duration_seconds_bucket{le=\"+Inf\"} %d\nrelay_batch_duration_seconds_sum %g\nrelay_batch_duration_seconds_count %d\n", m.batches, m.elapsed.Seconds(), m.batches)
	m.mu.Unlock()
	_, _ = w.Write(buf.Bytes())
}

func (m *metrics) handler(probe func(context.Context) error) http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("GET /metrics", m.scrape)
	mux.HandleFunc("GET /healthz", func(w http.ResponseWriter, _ *http.Request) { fmt.Fprintln(w, "alive") })
	mux.HandleFunc("GET /readyz", func(w http.ResponseWriter, r *http.Request) {
		ctx, cancel := context.WithTimeout(r.Context(), 3*time.Second)
		defer cancel()
		if probe(ctx) != nil {
			http.Error(w, "dependency unavailable", http.StatusServiceUnavailable)
			return
		}
		fmt.Fprintln(w, "ready")
	})
	return mux
}
