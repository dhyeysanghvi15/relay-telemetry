package main

import (
	"errors"
	"flag"
	"testing"
)

func TestUsageAndOptions(t *testing.T) {
	for _, args := range [][]string{nil, {"unknown"}, {"worker", "extra"}, {"health", "extra"}, {"publish"}, {"verify", "-run", "bad run"}, {"publish", "-run", "ok", "-timeout", "0s"}, {"verify", "-n", "0", "-run", "ID"}} {
		if err := run(t.Context(), args); err == nil {
			t.Errorf("accepted arguments %v", args)
		}
	}
	if err := run(t.Context(), []string{"--help"}); err != nil {
		t.Fatal(err)
	}
	if err := run(t.Context(), []string{"publish", "-h"}); !errors.Is(err, flag.ErrHelp) {
		t.Fatal(err)
	}
}
