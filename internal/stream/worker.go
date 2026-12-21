package stream

import (
	"context"
	"errors"
	"fmt"
	"log"
	"net"
	"net/http"
	"time"

	"github.com/twmb/franz-go/pkg/kgo"
)

type committer interface {
	CommitRecords(context.Context, ...*kgo.Record) error
}

// A failed chunk can already be partly visible. Retrying both inserts is
// safe for immutable records because the logical views use FINAL. Exhaustion
// is fatal: polling a later batch could advance offsets past the failed one.
func deliver(ctx context.Context, db *sink, group committer, records []*kgo.Record, m *metrics) error {
	start := time.Now()
	b, err := makeBatch(records)
	if err != nil {
		return err
	}
	for i := 0; ; i++ {
		err = db.write(ctx, b)
		m.setSink(err == nil)
		if err == nil {
			break
		}
		if i == 4 {
			return fmt.Errorf("write, offsets left uncommitted: %w", err)
		}
		delay := time.Duration(1<<i) * 250 * time.Millisecond
		log.Printf("write retry in %s: %v", delay, err)
		m.retries.Add(1)
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(delay):
		}
	}
	if err := group.CommitRecords(ctx, records...); err != nil {
		return fmt.Errorf("commit after write: %w", err)
	}
	m.committed(b, time.Since(start))
	return nil
}

// Worker processes a single topic until cancellation or a delivery failure.
func Worker(ctx context.Context, cfg Config) error {
	ctx, stop := context.WithCancel(ctx)
	defer stop()
	db := newSink(cfg)
	if err := db.setup(ctx); err != nil {
		return fmt.Errorf("schema setup: %w", err)
	}
	cl, err := kgo.NewClient(kgo.SeedBrokers(cfg.Brokers...), kgo.ConsumerGroup(cfg.Group),
		kgo.ConsumeTopics(cfg.Topic), kgo.ConsumeResetOffset(kgo.NewOffset().AtStart()),
		kgo.AllowAutoTopicCreation(), kgo.DisableAutoCommit(), kgo.BlockRebalanceOnPoll(),
		kgo.RebalanceTimeout(90*time.Second), kgo.FetchMaxWait(250*time.Millisecond))
	if err != nil {
		return err
	}
	defer cl.CloseAllowingRebalance()
	mon := &metrics{}
	mon.setSink(true)
	server := http.Server{
		Handler: mon.handler(func(ctx context.Context) error {
			_, err := db.query(ctx, "SELECT 1", nil)
			mon.setSink(err == nil)
			if err != nil {
				return err
			}
			return cl.Ping(ctx)
		}),
		ReadHeaderTimeout: 3 * time.Second,
		WriteTimeout:      5 * time.Second,
		IdleTimeout:       30 * time.Second,
	}
	listener, err := net.Listen("tcp", cfg.MetricsAddr)
	if err != nil {
		return err
	}
	go func() {
		if err := server.Serve(listener); err != nil && !errors.Is(err, http.ErrServerClosed) {
			log.Printf("metrics server: %v", err)
			stop()
		}
	}()
	defer server.Close()
	log.Printf("worker listening: topic=%s group=%s metrics=%s", cfg.Topic, cfg.Group, listener.Addr())
	for {
		fetches := cl.PollRecords(ctx, 2000)
		if ctx.Err() != nil {
			return ctx.Err()
		}
		if err := fetches.Err(); err != nil {
			return fmt.Errorf("fetch: %w", err)
		}
		if records := fetches.Records(); len(records) > 0 {
			// Limit the time partitions can be held during a rebalance.
			batchCtx, cancel := context.WithTimeout(ctx, 55*time.Second)
			err := deliver(batchCtx, db, cl, records, mon)
			cancel()
			if err != nil {
				return err
			}
		}
		cl.AllowRebalance()
	}
}

// Health checks local worker readiness, including broker and storage connectivity.
func Health(addr string) error {
	_, port, err := net.SplitHostPort(addr)
	if err != nil {
		return err
	}
	client := &http.Client{Timeout: 4 * time.Second}
	resp, err := client.Get("http://127.0.0.1:" + port + "/readyz")
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return fmt.Errorf("worker not ready: HTTP %d", resp.StatusCode)
	}
	return nil
}
