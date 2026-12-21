package stream

import (
	"bytes"
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/dhyeysanghvi15/relay-telemetry/internal/event"
	"github.com/twmb/franz-go/pkg/kgo"
)

type commitFunc func(ctx context.Context, records ...*kgo.Record) error

func (fn commitFunc) CommitRecords(ctx context.Context, records ...*kgo.Record) error {
	return fn(ctx, records...)
}

func TestFixtureBoundariesAndRouting(t *testing.T) {
	f := Fixture{"test-run", 10000}
	records := f.records(1, f.N)
	if len(records) != 11000 {
		t.Fatalf("published %d", len(records))
	}
	b, err := makeBatch(records)
	if err != nil {
		t.Fatal(err)
	}
	if b.good != 10800 || b.bad != 200 {
		t.Fatalf("%d good, %d bad", b.good, b.bad)
	}
	var good accepted
	if err := json.NewDecoder(&b.valid).Decode(&good); err != nil || good.ID != event.ID(f.Run, 1) {
		t.Fatalf("first row %+v: %v", good, err)
	}
	var bad rejected
	if err := json.NewDecoder(&b.quarantine).Decode(&bad); err != nil || bad.ID != event.ID(f.Run, 100) || bad.Run != f.Run || bad.Reason != event.ErrSchema.Error() {
		t.Fatalf("quarantine row %+v: %v", bad, err)
	}
}

func TestQuarantinePreservesBytesAndCoordinates(t *testing.T) {
	records := []*kgo.Record{
		{Topic: "audit", Partition: 2, Offset: 41, Value: []byte{0xff, 0, '\n'}},
		{Key: []byte("other:4"), Value: event.Encode("demo", 4, false)},
	}
	b, err := makeBatch(records)
	if err != nil || b.good != 0 || b.bad != 2 {
		t.Fatalf("batch %+v: %v", b, err)
	}
	decoder := json.NewDecoder(&b.quarantine)
	for i, r := range records {
		var row rejected
		if err := decoder.Decode(&row); err != nil {
			t.Fatal(err)
		}
		if i == 0 && (row.ID != "audit:2:41" || row.Run != "unattributed") {
			t.Fatalf("identity %+v", row)
		}
		if row.Raw != base64.StdEncoding.EncodeToString(r.Value) {
			t.Error("quarantined bytes changed")
		}
	}
}

func TestCommitOnlyAfterBothTablesSucceed(t *testing.T) {
	f := Fixture{"partial", 100}
	records := f.records(99, 100)
	var writes atomic.Int32
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		i := writes.Add(1)
		table := "relay_events"
		if i%2 == 0 {
			table = "relay_quarantine"
		}
		if r.URL.Query().Get("query") != "INSERT INTO default."+table+" FORMAT JSONEachRow" {
			t.Errorf("wrong query on attempt %d", i)
		}
		if r.URL.Query().Get("wait_end_of_query") != "1" {
			t.Error("missing server acknowledgement setting")
		}
		body, err := io.ReadAll(r.Body)
		if err != nil || !bytes.Contains(body, []byte("partial:")) {
			t.Errorf("empty insert: %s", body)
		}
		if i == 2 {
			http.Error(w, "fault", http.StatusServiceUnavailable)
		}
	}))
	defer server.Close()
	commits := 0
	group := commitFunc(func(ctx context.Context, rs ...*kgo.Record) error {
		commits++
		if writes.Load() != 4 || len(rs) != len(records) {
			t.Error("early or partial commit")
		}
		return nil
	})
	m := &metrics{}
	if err := deliver(t.Context(), newSink(Config{URL: server.URL}), group, records, m); err != nil {
		t.Fatal(err)
	}
	if commits != 1 || m.retries.Load() != 1 || m.good != 1 || m.bad != 2 || m.batches != 1 {
		t.Errorf("commits=%d retries=%d good=%d bad=%d", commits, m.retries.Load(), m.good, m.bad)
	}
}

func TestOutageNeverAdvancesOffsets(t *testing.T) {
	db := newSink(Config{URL: "http://127.0.0.1:1"})
	group := commitFunc(func(context.Context, ...*kgo.Record) error { t.Error("offset advanced"); return nil })
	m := &metrics{}
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	err := deliver(ctx, db, group, Fixture{"a", 1}.records(1, 1), m)
	if !errors.Is(err, context.Canceled) || m.batches != 0 || m.sinkUp.Load() != 0 {
		t.Fatalf("got %v", err)
	}
}

func TestFailedOffsetCommitIsFatal(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {}))
	defer server.Close()
	failure := errors.New("broker unavailable")
	group := commitFunc(func(context.Context, ...*kgo.Record) error { return failure })
	m := &metrics{}
	err := deliver(t.Context(), newSink(Config{URL: server.URL}), group, Fixture{"a", 1}.records(1, 1), m)
	if !errors.Is(err, failure) || m.batches != 0 || m.good != 0 {
		t.Fatalf("unexpected result %v", err)
	}
}

func TestEqualCountsCannotMaskDataLoss(t *testing.T) {
	for _, test := range []struct {
		name, rows          string
		missing, unexpected int
	}{
		{"reordered", "a:2\tok\na:1\tok\n", 0, 0},
		{"unexpected", "a:1\tok\na:3\tok\n", 1, 1},
		{"misrouted", "a:1\tok\na:2\tbad\n", 1, 1},
		{"duplicate", "a:1\tok\na:1\tok\n", 1, 1},
		{"empty", "", 2, 0},
	} {
		t.Run(test.name, func(t *testing.T) {
			r, err := compare(Fixture{"a", 2}, []byte(test.rows))
			if err != nil || r.Missing != test.missing || r.Unexpected != test.unexpected || r.OK != (test.missing+test.unexpected == 0) {
				t.Fatalf("%+v: %v", r, err)
			}
		})
	}
	if _, err := compare(Fixture{"a", 1}, []byte("broken")); err == nil {
		t.Error("malformed result accepted")
	}
}

func TestVerifyBothTablesAndInputGuards(t *testing.T) {
	var requests atomic.Int32
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		requests.Add(1)
		sql := r.URL.Query().Get("query")
		if strings.Count(sql, " FINAL WHERE run='job-1'") != 2 {
			t.Errorf("unexpected query: %s", sql)
		}
		for i := 1; i < 100; i++ {
			fmt.Fprintf(w, "job-1:%d\tok\n", i)
		}
		fmt.Fprint(w, "job-1:100\tbad\n")
	}))
	defer server.Close()
	cfg := Config{URL: server.URL}
	for _, bad := range []Fixture{{"", 1}, {"a' OR 1", 1}, {"a", -1}, {"a", 1000001}, {strings.Repeat("a", 49), 1}} {
		if err := Verify(t.Context(), cfg, bad, io.Discard); err == nil {
			t.Error("bad fixture accepted")
		}
	}
	var out bytes.Buffer
	if err := Verify(t.Context(), cfg, Fixture{"job-1", 100}, &out); err != nil {
		t.Fatal(err)
	}
	if requests.Load() != 1 || !strings.Contains(out.String(), `"ok":true`) {
		t.Error(out.String())
	}
}

func TestMetricsReadinessAndCumulativeBuckets(t *testing.T) {
	m := &metrics{}
	m.committed(&batch{good: 9, bad: 1}, 50*time.Millisecond)
	m.committed(&batch{good: 1}, 1*time.Second)
	h := m.handler(func(context.Context) error { return errors.New("down") })
	for path, status := range map[string]int{"/readyz": 503, "/healthz": 200, "/metrics": 200} {
		w := httptest.NewRecorder()
		h.ServeHTTP(w, httptest.NewRequest("GET", path, nil))
		if w.Code != status {
			t.Errorf("%s got %d", path, w.Code)
		}
		if path == "/metrics" {
			for _, want := range []string{`relay_records_total{outcome="accepted"} 10`, `relay_batch_duration_seconds_bucket{le="0.05"} 1`, `relay_batch_duration_seconds_bucket{le="+Inf"} 2`, `relay_batch_duration_seconds_count 2`} {
				if !strings.Contains(w.Body.String(), want) {
					t.Errorf("missing %q", want)
				}
			}
		}
	}
}
