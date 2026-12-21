package stream

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"regexp"
	"time"

	"github.com/dhyeysanghvi15/relay-telemetry/internal/event"
	"github.com/twmb/franz-go/pkg/kgo"
)

var runName = regexp.MustCompile(`^[a-zA-Z0-9_-]{1,48}$`)

// Fixture identifies an immutable, synthetic workload.
type Fixture struct {
	Run string
	N   int
}

func (f Fixture) check() error {
	if !runName.MatchString(f.Run) || f.N < 1 || f.N > 1_000_000 {
		return errors.New("use a 1–48 character alphanumeric, underscore or hyphen run ID and 1–1000000 events")
	}
	return nil
}

func (f Fixture) records(from, to int) []*kgo.Record {
	var records []*kgo.Record
	for i := from; i <= to; i++ {
		raw := event.Encode(f.Run, i, i%100 == 0)
		copies := 1
		if i%10 == 0 {
			copies++
		}
		for j := 0; j < copies; j++ {
			records = append(records, &kgo.Record{
				Key:     []byte(event.ID(f.Run, i)),
				Value:   raw,
				Headers: []kgo.RecordHeader{{Key: "run", Value: []byte(f.Run)}},
			})
		}
	}
	return records
}

// Publish sends all fixture deliveries and reports acknowledged record counts.
func Publish(ctx context.Context, cfg Config, f Fixture, out io.Writer) error {
	if err := f.check(); err != nil {
		return err
	}
	cl, err := kgo.NewClient(
		kgo.SeedBrokers(cfg.Brokers...),
		kgo.DefaultProduceTopic(cfg.Topic),
		kgo.AllowAutoTopicCreation(),
		kgo.RecordDeliveryTimeout(30*time.Second),
	)
	if err != nil {
		return err
	}
	defer cl.Close()
	start := time.Now()
	sent := 0
	for from := 1; from <= f.N; from += 2000 {
		records := f.records(from, min(from+1999, f.N))
		if err := cl.ProduceSync(ctx, records...).FirstErr(); err != nil {
			return fmt.Errorf("publish starting at %d: %w", from, err)
		}
		sent += len(records)
	}
	return json.NewEncoder(out).Encode(map[string]any{
		"run": f.Run, "logical": f.N, "published": sent, "duplicates": sent - f.N,
		"malformed_ids": f.N / 100, "publish_ms": time.Since(start).Milliseconds(),
	})
}

// Report compares logical ClickHouse rows against a fixture.
type Report struct {
	Run         string `json:"run"`
	Expected    int    `json:"expected"`
	Accepted    int    `json:"accepted"`
	Quarantined int    `json:"quarantined"`
	Missing     int    `json:"missing"`
	Unexpected  int    `json:"unexpected"`
	OK          bool   `json:"ok"`
}

// Build an independent manifest from run and sequence, without using the decoder.
// Counts alone cannot distinguish a lost event from an extra or misrouted one.
func compare(f Fixture, rows []byte) (Report, error) {
	report := Report{Run: f.Run, Expected: f.N}
	expected := make(map[string]bool, f.N)
	for i := 1; i <= f.N; i++ {
		expected[event.ID(f.Run, i)] = i%100 == 0
	}
	scan := bufio.NewScanner(bytes.NewReader(rows))
	for scan.Scan() {
		id, status, ok := bytes.Cut(scan.Bytes(), []byte{'\t'})
		if !ok || (string(status) != "ok" && string(status) != "bad") {
			return report, errors.New("malformed verification row")
		}
		bad := string(status) == "bad"
		if bad {
			report.Quarantined++
		} else {
			report.Accepted++
		}
		if want, found := expected[string(id)]; found && want == bad {
			delete(expected, string(id))
		} else {
			report.Unexpected++
		}
	}
	if err := scan.Err(); err != nil {
		return report, err
	}
	report.Missing = len(expected)
	report.OK = report.Missing == 0 && report.Unexpected == 0
	return report, nil
}

// Verify polls for the complete expected set until success or cancellation.
func Verify(ctx context.Context, cfg Config, f Fixture, out io.Writer) error {
	if err := f.check(); err != nil {
		return err
	}
	// check() restricts Run to a short, SQL-safe identifier.
	sql := fmt.Sprintf("SELECT id,'ok' AS status FROM default.relay_events FINAL WHERE run='%[1]s' "+
		"UNION ALL SELECT id,'bad' AS status FROM default.relay_quarantine FINAL WHERE run='%[1]s' "+
		"FORMAT TabSeparated", f.Run)
	db := newSink(cfg)
	var report Report
	var lastErr error
	for {
		rows, err := db.query(ctx, sql, nil)
		if err == nil {
			report, err = compare(f, rows)
			if err != nil {
				return err
			}
			if report.OK {
				return json.NewEncoder(out).Encode(report)
			}
		}
		lastErr = err
		select {
		case <-ctx.Done():
			if report.Run != "" {
				_ = json.NewEncoder(out).Encode(report)
			}
			if lastErr != nil {
				return fmt.Errorf("verification timed out: %w", lastErr)
			}
			return fmt.Errorf("verification incomplete: %w", ctx.Err())
		case <-time.After(500 * time.Millisecond):
		}
	}
}
