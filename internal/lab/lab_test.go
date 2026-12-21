package lab

import (
	"bytes"
	"encoding/json"
	"os"
	"testing"

	"github.com/dhyeysanghvi15/relay-telemetry/internal/event"
)

func TestAccounting(t *testing.T) {
	traces, err := Generate()
	if err != nil {
		t.Fatal(err)
	}
	if len(traces.Scenarios) != 4 {
		t.Fatal("wrong drill count")
	}
	for _, s := range traces.Scenarios {
		t.Run(s.ID, func(t *testing.T) {
			if len(s.Frames) != Duration+1 {
				t.Fatal("truncated")
			}
			var prev Frame
			for tick, f := range s.Frames {
				if f.Tick != tick || f.Sent != f.Accepted+f.Quarantined+f.Pending || f.Pending < 0 || f.InRate != f.Sent-prev.Sent || f.OutRate != f.Accepted+f.Quarantined-prev.Accepted-prev.Quarantined || f.OutRate > capacity || f.Late > f.Accepted+f.Quarantined || f.Alerts > f.Accepted || f.P95 < 0 {
					t.Fatalf("accounting at %ds: %+v", tick, f)
				}
				if f.Accepted < prev.Accepted || f.Quarantined < prev.Quarantined || f.Duplicates < prev.Duplicates || f.Late < prev.Late || f.Alerts < prev.Alerts {
					t.Fatalf("counter fell at %ds", tick)
				}
				if f.OutRate == 0 && f.P95 != 0 {
					t.Fatalf("lag without delivery at %ds", tick)
				}
				if s.ID == "outage" && tick >= s.Incident && tick < s.Recovery && (f.OutRate != 0 || f.Pending <= prev.Pending) {
					t.Fatalf("worker active at %ds", tick)
				}
				prev = f
			}
			if prev.Pending != 0 || prev.Sent == 0 {
				t.Fatal("unfinished run")
			}
			switch s.ID {
			case "redelivery":
				if prev.Duplicates != s.Frames[19].Sent-s.Frames[16].Sent {
					t.Fatal("replay mismatch")
				}
			case "late":
				if prev.Late != s.Frames[35].Sent/4-s.Frames[11].Sent/4 {
					t.Fatal("wrong late count")
				}
			case "schema":
				if prev.Quarantined != s.Frames[33].Sent/5-s.Frames[13].Sent/5 {
					t.Fatal("wrong quarantine count")
				}
			case "outage":
				if prev.Late == 0 || s.Frames[s.Recovery].P95 < 15000 {
					t.Fatal("backlog not observable")
				}
			}
			if s.ID != "schema" && prev.Alerts != prev.Sent/97 {
				t.Fatal("alert lost or double-counted")
			}
		})
	}
}
func TestPublishedTrace(t *testing.T) {
	data, err := Generate()
	if err != nil {
		t.Fatal(err)
	}
	rendered, err := json.Marshal(data)
	if err != nil {
		t.Fatal(err)
	}
	saved, err := os.ReadFile("../../web/traces.json")
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(bytes.TrimSpace(saved), rendered) {
		t.Fatal("demo trace drift: run make traces")
	}
}
func TestManifestFaults(t *testing.T) {
	if _, err := Run("other"); err == nil {
		t.Fatal("unknown scenario")
	}
	l := newLedger()
	m := message{"x:1", event.Encode("x", 1, false), 100}
	if _, err := l.accept(m, 100); err == nil {
		t.Fatal("unknown event")
	}
	l.manifest[m.id] = stored
	if l.verify() == nil {
		t.Fatal("lost event")
	}
	if _, err := l.accept(m, 0); err == nil {
		t.Fatal("clock error")
	}
	l.receipts[m.id] = rejected
	if l.verify() == nil {
		t.Fatal("misrouted record with same count")
	}
	delete(l.receipts, m.id)
	l.receipts["other"] = stored
	if l.verify() == nil {
		t.Fatal("same count, wrong ID")
	}
}
func TestQuantile(t *testing.T) {
	if p95(nil) != 0 || p95([]int{6}) != 6 || p95([]int{99, 1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15, 16, 17, 18, 19}) != 19 {
		t.Fatal("nearest rank")
	}
}
func BenchmarkOutage(b *testing.B) {
	b.ReportAllocs()
	for b.Loop() {
		if _, err := Run("outage"); err != nil {
			b.Fatal(err)
		}
	}
}
