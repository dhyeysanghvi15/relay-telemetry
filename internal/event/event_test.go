package event

import (
	"bytes"
	"errors"
	"testing"
)

func TestCodec(t *testing.T) {
	seen := map[string]bool{}
	for i := 1; i <= 1000; i++ {
		want := Fixture("build_01-dev", i)
		got, err := DecodeKeyed(want.ID, Encode(want.Run, i, false))
		if err != nil || got != want {
			t.Fatalf("event %d: %+v %v", i, got, err)
		}
		if (got.Action == AdminGrant) != (i%97 == 0) {
			t.Fatalf("incorrect synthetic grant %d", i)
		}
		seen[got.Region] = true
	}
	if len(seen) != 12 {
		t.Fatal(seen)
	}
}
func TestReject(t *testing.T) {
	valid := Encode("a", 1, false)
	bad := Fixture("b", 1)
	bad.Actor = ""
	for _, tt := range []struct {
		name string
		data []byte
		want error
	}{
		{"empty", nil, ErrSize},
		{"too large", bytes.Repeat([]byte("x"), MaxBytes+1), ErrSize},
		{"missing field", bad.Bytes(), ErrInvalid},
		{"invalid run", Encode("run/2", 1, false), ErrInvalid},
		{"v2", Encode("a", 1, true), ErrSchema},
		{"zero", Encode("a", 0, false), ErrInvalid},
		{"trailing document", append(append([]byte{}, valid...), valid...), ErrJSON},
		{"truncated", valid[:20], ErrJSON},
		{"extra key", bytes.Replace(valid, []byte("{"), []byte(`{"new":true,`), 1), ErrJSON},
		{"key mismatch", Encode("a", 2, false), ErrInvalid},
	} {
		t.Run(tt.name, func(t *testing.T) {
			if _, err := DecodeKeyed("a:1", tt.data); !errors.Is(err, tt.want) {
				t.Fatalf("got %v, want %v", err, tt.want)
			}
		})
	}
}
func FuzzDecode(f *testing.F) {
	f.Add(Encode("seed", 1, false))
	f.Add(Encode("seed", 2, true))
	f.Add([]byte("{}"))
	f.Fuzz(func(t *testing.T, b []byte) {
		e, err := Decode(b)
		if err == nil {
			again, err := DecodeKeyed(e.ID, e.Bytes())
			if err != nil || again != e {
				t.Fatal("unstable event")
			}
		}
	})
}
func BenchmarkDecode(b *testing.B) {
	data := Encode("throughput", 42, false)
	b.ReportAllocs()
	b.SetBytes(int64(len(data)))
	for b.Loop() {
		if _, err := DecodeKeyed("throughput:42", data); err != nil {
			b.Fatal(err)
		}
	}
}
