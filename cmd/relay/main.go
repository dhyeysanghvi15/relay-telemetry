// Command relay produces portable, deterministic reliability traces.
package main

import (
	"encoding/json"
	"fmt"
	"os"

	"github.com/dhyeysanghvi15/relay-telemetry/internal/lab"
)

func main() {
	data, err := lab.Generate()
	if err == nil {
		err = json.NewEncoder(os.Stdout).Encode(data)
	}
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}
