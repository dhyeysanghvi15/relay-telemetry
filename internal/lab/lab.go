// Package lab runs a deterministic, virtual-clock model of the ingest path.
// It shares the wire codec with cmd/stream but uses in-process queues and an
// independent source manifest. Ticks are simulated seconds, never benchmarks.
package lab

import (
	"errors"
	"fmt"
	"math"
	"sort"

	"github.com/dhyeysanghvi15/relay-telemetry/internal/event"
)

type Trace struct {
	Version   int        `json:"version"`
	Scenarios []Scenario `json:"scenarios"`
}
type Scenario struct {
	ID          string  `json:"id"`
	Name        string  `json:"name"`
	Description string  `json:"description"`
	Incident    int     `json:"incident"`
	Recovery    int     `json:"recovery"`
	Frames      []Frame `json:"frames"`
	Log         []Entry `json:"log"`
}
type Entry struct {
	Tick   int    `json:"tick"`
	Level  string `json:"level"`
	Title  string `json:"title"`
	Detail string `json:"detail"`
}
type Frame struct {
	Tick        int `json:"tick"`
	Sent        int `json:"sent"`
	Accepted    int `json:"accepted"`
	Quarantined int `json:"quarantined"`
	Duplicates  int `json:"duplicates"`
	Pending     int `json:"pending"`
	Late        int `json:"late"`
	Alerts      int `json:"alerts"`
	P95         int `json:"p95_ms"`
	InRate      int `json:"in_rate"`
	OutRate     int `json:"out_rate"`
}

const (
	Duration      = 60
	capacity      = 1050
	lateThreshold = 5000
)

func Generate() (Trace, error) {
	t := Trace{Version: 1}
	for _, id := range []string{"outage", "redelivery", "schema", "late"} {
		s, err := Run(id)
		if err != nil {
			return Trace{}, err
		}
		t.Scenarios = append(t.Scenarios, s)
	}
	return t, nil
}

type message struct {
	id      string
	payload []byte
	created int64
}
type outcome uint8

const (
	stored outcome = iota + 1
	rejected
)

type ledger struct {
	manifest map[string]outcome
	receipts map[string]outcome
	totals   Frame
}

func newLedger() *ledger {
	return &ledger{manifest: make(map[string]outcome), receipts: make(map[string]outcome)}
}
func (l *ledger) accept(m message, now int64) (int, error) {
	if _, exists := l.manifest[m.id]; !exists {
		return 0, fmt.Errorf("unknown ID %q", m.id)
	}
	if _, seen := l.receipts[m.id]; seen {
		l.totals.Duplicates++
		return -1, nil
	}
	age := int(now - m.created)
	if age < 0 {
		return 0, errors.New("arrival predates source")
	}
	e, err := event.DecodeKeyed(m.id, m.payload)
	if err != nil {
		l.receipts[m.id] = rejected
		l.totals.Quarantined++
	} else {
		l.receipts[m.id] = stored
		l.totals.Accepted++
		if e.Action == event.AdminGrant {
			l.totals.Alerts++
		}
	}
	if age > lateThreshold {
		l.totals.Late++
	}
	return age, nil
}
func (l *ledger) verify() error {
	if len(l.receipts) != len(l.manifest) {
		return fmt.Errorf("mismatched receipt and source counts: %d vs %d", len(l.receipts), len(l.manifest))
	}
	for id, want := range l.manifest {
		if l.receipts[id] != want {
			return fmt.Errorf("missing or misrouted event %s", id)
		}
	}
	return nil
}
func p95(lags []int) int {
	if len(lags) == 0 {
		return 0
	}
	sort.Ints(lags)
	return lags[(95*len(lags)-1)/100]
}
func plan(id string) (Scenario, error) {
	s := Scenario{ID: id, Incident: 16, Recovery: 32}
	switch id {
	case "outage":
		s.Name = "Consumer outage"
		s.Description = "The worker goes offline for 16 seconds. Producers keep writing while the queue grows."
	case "redelivery":
		s.Name = "Crash & replay"
		s.Description = "A crash after a write leaves offsets uncommitted. Restarting the worker delivers a batch twice."
		s.Incident = 20
		s.Recovery = 26
	case "schema":
		s.Name = "Schema drift"
		s.Description = "A producer sends an unsupported event version. The worker isolates invalid records and keeps processing valid traffic."
		s.Incident = 14
		s.Recovery = 34
	case "late":
		s.Name = "Late arrivals"
		s.Description = "One in four events is held for eight seconds. Out-of-order arrivals test whether all source IDs reach the sink."
		s.Incident = 12
		s.Recovery = 36
	default:
		return s, fmt.Errorf("unknown scenario %q", id)
	}
	return s, nil
}
func (s *Scenario) add(t int, level, title, detail string) {
	s.Log = append(s.Log, Entry{t, level, title, detail})
}
func (s *Scenario) milestones(t int) {
	if t == 0 {
		s.add(t, "info", "Source connected", "Twelve synthetic AWS regions share one source manifest.")
	}
	if t == s.Incident {
		switch s.ID {
		case "outage":
			s.add(t, "warn", "Consumer offline", "Reads paused. The source continues writing to the queue.")
		case "redelivery":
			s.add(t, "warn", "Worker stopped", "The last three batches reached storage before the offset commit.")
		case "schema":
			s.add(t, "warn", "Unknown version", "Every fifth event now declares schema v2. These records go to quarantine.")
		case "late":
			s.add(t, "warn", "Delivery delayed", "Every fourth event is held upstream for eight seconds.")
		}
	}
	if t == s.Recovery {
		switch s.ID {
		case "outage":
			s.add(t, "info", "Worker restarted", "The consumer is draining the backlog while new events arrive.")
		case "redelivery":
			s.add(t, "info", "Offsets replayed", "The consumer reads the last three batches first. Existing IDs are counted once.")
		case "schema":
			s.add(t, "ok", "Producer rolled back", "Version 1 traffic has resumed. Quarantined events remain isolated for review.")
		case "late":
			s.add(t, "info", "Link restored", "No new delays. The remaining held events will arrive over the next eight seconds.")
		}
	}
}

// Run models delivery order separately from source order. A replay goes through
// the same receipt check as the first delivery, and consumes worker capacity.
func Run(id string) (Scenario, error) {
	s, err := plan(id)
	if err != nil {
		return s, err
	}
	l := newLedger()
	var queue, replay []message
	delayed := map[int][]message{}
	cleared := false
	s.milestones(0)
	s.Frames = append(s.Frames, Frame{})
	for tick := 1; tick <= Duration; tick++ {
		s.milestones(tick)
		active := tick >= s.Incident && tick < s.Recovery
		queue = append(queue, delayed[tick]...)
		delete(delayed, tick)
		if id == "redelivery" && tick == s.Recovery {
			queue = append(replay, queue...)
		}
		// Fixed deterministic workload, shared across drills.
		count := 420 + (tick*83)%148 + int(39*math.Sin(float64(tick)*0.72))
		for j := 0; j < count; j++ {
			n := len(l.manifest) + 1
			e := event.Fixture(id, n)
			e.OccurredAt = event.StartMS + int64((tick-1)*1000+(j*1000)/count)
			want := stored
			if id == "schema" && active && n%5 == 0 {
				e.Version = 2
				want = rejected
			}
			m := message{e.ID, e.Bytes(), e.OccurredAt}
			l.manifest[e.ID] = want
			if active && id == "late" && n%4 == 0 {
				delayed[tick+8] = append(delayed[tick+8], m)
				continue
			}
			if id == "redelivery" && tick >= s.Incident-3 && tick < s.Incident {
				replay = append(replay, m)
			}
			queue = append(queue, m)
		}
		reads := min(capacity, len(queue))
		if active && (id == "outage" || id == "redelivery") {
			reads = 0
		}
		lags := make([]int, 0, reads)
		for _, m := range queue[:reads] {
			age, err := l.accept(m, event.StartMS+int64(tick*1000))
			if err != nil {
				return s, err
			}
			if age >= 0 {
				lags = append(lags, age)
			}
		}
		queue = queue[reads:]
		f := l.totals
		f.Tick = tick
		f.Sent = len(l.manifest)
		f.Pending = f.Sent - len(l.receipts)
		f.InRate = count
		f.OutRate = len(lags)
		f.P95 = p95(lags)
		if f.Pending == 0 && tick >= s.Recovery && !cleared && id != "schema" {
			s.add(tick, "ok", "Backlog cleared", "Every source ID has a receipt. New events continue to arrive.")
			cleared = true
		}
		s.Frames = append(s.Frames, f)
	}
	if len(delayed) > 0 || len(queue) > 0 {
		return s, errors.New("unfinished work at end of scenario")
	}
	if err := l.verify(); err != nil {
		return s, err
	}
	s.add(Duration, "ok", "Audit complete", fmt.Sprintf("Verified all %d IDs against the source manifest. %d accepted, %d quarantined.", len(l.manifest), l.totals.Accepted, l.totals.Quarantined))
	return s, nil
}
