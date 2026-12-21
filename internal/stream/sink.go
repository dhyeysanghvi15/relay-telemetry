// Package stream implements the Kafka to ClickHouse delivery path for Relay.
package stream

import (
	"bytes"
	"context"
	"encoding/base64"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strings"
	"time"

	"github.com/dhyeysanghvi15/relay-telemetry/internal/event"
	"github.com/twmb/franz-go/pkg/kgo"
)

// Config describes one worker or test client connected to the local stack.
type Config struct {
	Brokers     []string
	Topic       string
	Group       string
	URL         string
	User        string
	Password    string
	MetricsAddr string
}

type sink struct {
	cfg    Config
	client *http.Client
}

func newSink(cfg Config) *sink {
	return &sink{cfg: cfg, client: &http.Client{Timeout: 8 * time.Second}}
}

// Keep data separate from SQL. wait_end_of_query surfaces ClickHouse exceptions
// that could otherwise arrive after a successful HTTP status.
func (s *sink) query(ctx context.Context, sql string, data []byte) ([]byte, error) {
	q := url.Values{"query": {sql}, "wait_end_of_query": {"1"}}
	req, err := http.NewRequestWithContext(ctx, "POST", strings.TrimSuffix(s.cfg.URL, "/")+"/?"+q.Encode(), bytes.NewReader(data))
	if err != nil {
		return nil, err
	}
	req.SetBasicAuth(s.cfg.User, s.cfg.Password)
	resp, err := s.client.Do(req)
	if err != nil {
		return nil, err
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		msg, _ := io.ReadAll(io.LimitReader(resp.Body, 300))
		return nil, fmt.Errorf("clickhouse HTTP %d: %s", resp.StatusCode, strings.TrimSpace(string(msg)))
	}
	return io.ReadAll(resp.Body)
}

const columns = "run String, id String, partition_id Int32, kafka_offset Int64"
const eventsDDL = "CREATE TABLE IF NOT EXISTS default.relay_events (" + columns +
	", seq UInt64, region LowCardinality(String), action LowCardinality(String), actor String, occurred_at_ms Int64) " +
	"ENGINE = ReplacingMergeTree(kafka_offset) ORDER BY (run, id)"
const quarantineDDL = "CREATE TABLE IF NOT EXISTS default.relay_quarantine (" + columns +
	", reason String, raw_base64 String) ENGINE = ReplacingMergeTree(kafka_offset) ORDER BY (run, id, raw_base64)"

func (s *sink) setup(ctx context.Context) error {
	for _, sql := range []string{eventsDDL, quarantineDDL} {
		if _, err := s.query(ctx, sql, nil); err != nil {
			return err
		}
	}
	return nil
}

type envelope struct {
	Run       string `json:"run"`
	ID        string `json:"id"`
	Partition int32  `json:"partition_id"`
	Offset    int64  `json:"kafka_offset"`
}

type accepted struct {
	envelope
	Seq        int    `json:"seq"`
	Region     string `json:"region"`
	Action     string `json:"action"`
	Actor      string `json:"actor"`
	OccurredAt int64  `json:"occurred_at_ms"`
}

type rejected struct {
	envelope
	Reason string `json:"reason"`
	Raw    string `json:"raw_base64"`
}

type batch struct {
	valid, quarantine bytes.Buffer
	good, bad         int
}

func makeBatch(records []*kgo.Record) (*batch, error) {
	b := new(batch)
	okEncoder, badEncoder := json.NewEncoder(&b.valid), json.NewEncoder(&b.quarantine)
	for _, r := range records {
		e, err := event.DecodeKeyed(string(r.Key), r.Value)
		if err == nil {
			row := accepted{
				envelope: envelope{Run: e.Run, ID: e.ID, Partition: r.Partition, Offset: r.Offset},
				Seq:      e.Seq, Region: e.Region, Action: e.Action, Actor: e.Actor, OccurredAt: e.OccurredAt,
			}
			if err := okEncoder.Encode(row); err != nil {
				return nil, err
			}
			b.good++
			continue
		}
		// A malformed JSON value cannot tell us which fixture emitted it.
		// Use the producer's independent header and key, or the Kafka coordinates.
		key := envelope{Run: "unattributed", ID: string(r.Key), Partition: r.Partition, Offset: r.Offset}
		if key.ID == "" {
			key.ID = fmt.Sprintf("%s:%d:%d", r.Topic, r.Partition, r.Offset)
		}
		for _, h := range r.Headers {
			if h.Key == "run" && runName.Match(h.Value) {
				key.Run = string(h.Value)
			}
		}
		row := rejected{envelope: key, Reason: err.Error(), Raw: base64.StdEncoding.EncodeToString(r.Value)}
		if err := badEncoder.Encode(row); err != nil {
			return nil, err
		}
		b.bad++
	}
	return b, nil
}

func (s *sink) write(ctx context.Context, b *batch) error {
	if b.good > 0 {
		if _, err := s.query(ctx, "INSERT INTO default.relay_events FORMAT JSONEachRow", b.valid.Bytes()); err != nil {
			return err
		}
	}
	if b.bad > 0 {
		if _, err := s.query(ctx, "INSERT INTO default.relay_quarantine FORMAT JSONEachRow", b.quarantine.Bytes()); err != nil {
			return err
		}
	}
	return nil
}
