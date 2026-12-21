// Package event defines Relay's synthetic audit-event contract. It is not a
// parser for native CloudTrail JSON. Adapt real sources upstream.
package event

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"regexp"
	"strconv"
)

const (
	StartMS    int64 = 1767225600000 // 2026-01-01 00:00:00 UTC
	MaxBytes         = 16384
	AdminGrant       = "AttachAdminPolicy"
)

var regions = [...]string{"us-east-1", "us-west-2", "eu-west-1", "eu-central-1", "ap-south-1", "ap-southeast-1", "ca-central-1", "ap-northeast-1", "us-east-2", "us-west-1", "sa-east-1", "eu-west-2"}
var actions = [...]string{"GetObject", "ConsoleLogin", "DescribeInstances", "ListBuckets", "GetRole", "PutObject", "AssumeRole"}
var validRun = regexp.MustCompile(`^[a-zA-Z0-9_-]{1,48}$`)

type Event struct {
	Version    int    `json:"version"`
	ID         string `json:"id"`
	Run        string `json:"run"`
	Seq        int    `json:"seq"`
	Region     string `json:"region"`
	Action     string `json:"action"`
	Actor      string `json:"actor"`
	OccurredAt int64  `json:"occurred_at_ms"`
}

func ID(run string, n int) string { return run + ":" + strconv.Itoa(n) }
func Fixture(run string, n int) Event {
	a := actions[uint(n)%uint(len(actions))]
	if n%97 == 0 {
		a = AdminGrant
	}
	return Event{Version: 1, ID: ID(run, n), Run: run, Seq: n, Region: regions[uint(n)%uint(len(regions))],
		Action: a, Actor: "user-" + strconv.Itoa(n%127), OccurredAt: StartMS + int64(n)}
}
func Encode(run string, n int, bad bool) []byte {
	e := Fixture(run, n)
	if bad {
		e.Version = 2
	}
	return e.Bytes()
}
func (e Event) Bytes() []byte { b, _ := json.Marshal(e); return b }

var (
	ErrSchema  = errors.New("unsupported_version")
	ErrInvalid = errors.New("invalid_fields")
	ErrJSON    = errors.New("invalid_json")
	ErrSize    = errors.New("invalid_size")
)

func Decode(raw []byte) (Event, error) {
	if len(raw) == 0 || len(raw) > MaxBytes {
		return Event{}, ErrSize
	}
	var e Event
	d := json.NewDecoder(bytes.NewReader(raw))
	d.DisallowUnknownFields()
	if d.Decode(&e) != nil || d.Decode(new(any)) != io.EOF {
		return Event{}, ErrJSON
	}
	if e.Version != 1 {
		return Event{}, ErrSchema
	}
	if e.Seq <= 0 || !validRun.MatchString(e.Run) || ID(e.Run, e.Seq) != e.ID || e.OccurredAt <= 0 || !validRun.MatchString(e.Actor) || !validRun.MatchString(e.Region) || !validRun.MatchString(e.Action) {
		return Event{}, ErrInvalid
	}
	return e, nil
}

// DecodeKeyed also checks that the transport and payload agree about identity.
func DecodeKeyed(key string, raw []byte) (Event, error) {
	e, err := Decode(raw)
	if err == nil && key != e.ID {
		return Event{}, fmt.Errorf("%w: key mismatch", ErrInvalid)
	}
	return e, err
}
