// Command stream runs the Kafka-backed Relay lab.
package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"log"
	"os"
	"os/signal"
	"strings"
	"syscall"
	"time"

	"github.com/dhyeysanghvi15/relay-telemetry/internal/stream"
)

func env(name, fallback string) string {
	if value := os.Getenv(name); value != "" {
		return value
	}
	return fallback
}

const usage = "usage: stream worker | health | publish -run ID [-n 10000] | verify -run ID [-n 10000] [-timeout 90s]"

func run(ctx context.Context, args []string) error {
	cfg := stream.Config{
		Brokers:     strings.Split(env("KAFKA_BROKERS", "localhost:9092"), ","),
		Topic:       env("KAFKA_TOPIC", "relay-audit"),
		Group:       env("KAFKA_GROUP", "relay-v1"),
		URL:         env("CLICKHOUSE_URL", "http://localhost:8123"),
		User:        env("CLICKHOUSE_USER", "default"),
		Password:    os.Getenv("CLICKHOUSE_PASSWORD"),
		MetricsAddr: env("METRICS_ADDR", ":9091"),
	}
	if len(args) == 0 {
		return errors.New(usage)
	}
	switch args[0] {
	case "worker":
		if len(args) > 1 {
			return errors.New(usage)
		}
		return stream.Worker(ctx, cfg)
	case "health":
		if len(args) > 1 {
			return errors.New(usage)
		}
		return stream.Health(cfg.MetricsAddr)
	case "-h", "--help", "help":
		fmt.Println(usage)
		return nil
	case "publish", "verify":
		var f stream.Fixture
		fs := flag.NewFlagSet(args[0], flag.ContinueOnError)
		fs.StringVar(&f.Run, "run", "", "unique fixture run identifier (required)")
		fs.IntVar(&f.N, "n", 10000, "logical event count")
		timeout := fs.Duration("timeout", 90*time.Second, "operation deadline")
		if err := fs.Parse(args[1:]); err != nil {
			return err
		}
		if fs.NArg() != 0 || *timeout <= 0 {
			return errors.New(usage)
		}
		ctx, cancel := context.WithTimeout(ctx, *timeout)
		defer cancel()
		if args[0] == "publish" {
			return stream.Publish(ctx, cfg, f, os.Stdout)
		}
		return stream.Verify(ctx, cfg, f, os.Stdout)
	default:
		return errors.New(usage)
	}
}

func main() {
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	if err := run(ctx, os.Args[1:]); err != nil && !errors.Is(err, flag.ErrHelp) {
		if ctx.Err() != nil && len(os.Args) > 1 && os.Args[1] == "worker" {
			return
		}
		log.Fatal(err)
	}
}
