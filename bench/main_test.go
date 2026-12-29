package main

import (
	"bytes"
	"context"
	"encoding/json"
	"strings"
	"testing"
	"time"
)

// smoke runs one scenario on SQLite with tiny sizes, so a broken phase
// fails here instead of in a long run.
func smoke(t *testing.T, want string, args ...string) {
	t.Helper()
	var out bytes.Buffer
	args = append([]string{"-system", "sqlite", "-sqlite-dir", t.TempDir(), "-producers", "2", "-conc", "4", "-warmup", "5",
		"-probes", "3", "-gap", "1ms", "-span", "2ms", "-timeout", "1m", "-payload", "256"}, args...)
	if err := mainErr(context.Background(), args, &out); err != nil {
		t.Fatalf("%v\n%s", err, out.String())
	}
	if !strings.Contains(out.String(), want) {
		t.Fatalf("no %q row:\n%s", want, out.String())
	}
	t.Log(out.String())
}

func TestSmokeInsert(t *testing.T) {
	smoke(t, "| insert | sqlite | 50 |", "-scenario", "insert", "-jobs", "50")
}

func TestSmokeE2E(t *testing.T) {
	smoke(t, "| e2e | sqlite | 30 | 50 |", "-scenario", "e2e", "-jobs", "50", "-backlog", "30")
}

func TestSmokeClaimOther(t *testing.T) {
	smoke(t, "| claim | sqlite | other | 40 |", "-scenario", "claim", "-backlog", "40", "-claims", "3", "-batch", "2")
}

func TestSmokeClaimSame(t *testing.T) {
	smoke(t, "| claim | sqlite | same | 40 | 3 | 2 |", "-scenario", "claim", "-backlog", "40", "-kind", "same", "-claims", "3", "-batch", "2")
}

func TestSmokeAdmission(t *testing.T) {
	smoke(t, "| admission | sqlite | 10 | 20 |", "-scenario", "admission", "-active", "10", "-jobs", "20")
}

func TestSmokeCalls(t *testing.T) {
	smoke(t, "| calls | sqlite | 10 | 3 |", "-scenario", "calls", "-runs", "10", "-calls", "3")
}

func TestPaddedSize(t *testing.T) {
	m := padded(msg{T: time.Now().UnixNano(), K: kindTput, N: 7}, 256)
	b, err := json.Marshal(m)
	if err != nil {
		t.Fatal(err)
	}
	if n := len(b); n != 256 {
		t.Fatalf("payload is %d bytes, want 256", n)
	}
}

func TestPercentileNearestRank(t *testing.T) {
	s := make([]time.Duration, 100)
	for i := range s {
		s[i] = time.Duration(i + 1)
	}
	for p, want := range map[int]time.Duration{50: 50, 99: 99, 100: 100} {
		if got := percentile(s, p); got != want {
			t.Errorf("p%d = %d, want %d", p, got, want)
		}
	}
}
