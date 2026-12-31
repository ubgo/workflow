//go:build !v02

package main

import (
	"bytes"
	"context"
	"encoding/json"
	"os"
	"strings"
	"testing"
	"time"
)

// TestMain lets the test program be the sending process of the wake
// scenario, which starts its own program again.
func TestMain(m *testing.M) {
	if os.Getenv(envSender) != "" {
		main()
		os.Exit(0)
	}
	os.Exit(m.Run())
}

// smoke runs one scenario on SQLite with tiny sizes, so a broken phase
// fails here instead of in a long run.
func smoke(t *testing.T, want string, args ...string) string {
	t.Helper()
	var out bytes.Buffer
	args = append([]string{"-system", "sqlite", "-sqlite-dir", t.TempDir(), "-header", "-producers", "2", "-conc", "4", "-warmup", "5",
		"-probes", "3", "-gap", "1ms", "-span", "2ms", "-timeout", "1m", "-payload", "256"}, args...)
	if err := mainErr(context.Background(), args, &out); err != nil {
		t.Fatalf("%v\n%s", err, out.String())
	}
	if !strings.Contains(out.String(), want) {
		t.Fatalf("no %q row:\n%s", want, out.String())
	}
	wide := -1
	for l := range strings.Lines(out.String()) { // every row is as wide as its head
		if !strings.HasPrefix(l, "|") {
			continue
		}
		if n := strings.Count(l, "|"); wide >= 0 && n != wide {
			t.Fatalf("a row of %d bars under a head of %d:\n%s", n, wide, out.String())
		} else {
			wide = n
		}
	}
	t.Log("\n" + out.String())
	return out.String()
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

func TestSmokeWake(t *testing.T) {
	smoke(t, "| wake | sqlite | polling only | 6 |", "-scenario", "wake", "-wake", "poll", "-parked", "6", "-send-gap", "5ms")
}

func TestSmokeLimits(t *testing.T) {
	smoke(t, "| limits | sqlite | 40 | 3 | 4 |", "-scenario", "limits", "-runs", "40", "-limit", "3", "-workers", "4", "-full", "12", "-full-hold", "20ms")
}

// In a test the engine always checks goroutines, so both columns measure
// the same here; the program itself is what turns it on and off.
func TestSmokeGoroutines(t *testing.T) {
	smoke(t, "| goroutines | sqlite | 6 | 3 | 20 |", "-scenario", "goroutines", "-runs", "6", "-calls", "3", "-frames", "2,20")
	smoke(t, "| goroutines | memory | 50 | 3 | 20 |", "-scenario", "goroutines", "-system", "memory", "-runs", "50", "-calls", "3", "-frames", "2,20")
}

func TestSmokeHistory(t *testing.T) {
	for _, grow := range []string{growFill, growCalls} {
		smoke(t, "| history | sqlite | 200 B | 60 |", "-scenario", "history", "-grow", grow, "-marks", "20,60", "-fresh", "3", "-passes", "2")
	}
}

func TestSmokeFanout(t *testing.T) {
	smoke(t, "| fanout | sqlite | 30 | no | 2 |", "-scenario", "fanout", "-items", "30", "-workers", "2")
	smoke(t, "| fanout | sqlite | 30 | yes | 2 |", "-scenario", "fanout", "-items", "30", "-workers", "2", "-together")
}

// Repeats print the median and the range, and labels once.
func TestRepeats(t *testing.T) {
	out := smoke(t, "| insert | sqlite | 10 | 2 |", "-scenario", "insert", "-jobs", "10", "-repeats", "3")
	if !strings.Contains(out, " to ") {
		t.Fatalf("no range:\n%s", out)
	}
	row := []cell{num(3, 1, " s"), num(1, 1, " s"), num(2, 1, " s")}
	if got, want := merge(row), "2.0 s (1.0 s to 3.0 s)"; got != want {
		t.Fatalf("three repeats read %q, want %q", got, want)
	}
	if got, want := merge(row[:2]), "2.0 s (1.0 s to 3.0 s)"; got != want {
		t.Fatalf("two repeats read %q, want %q", got, want)
	}
}

// River has no row but n/a where it lacks the thing, and needs no server for
// that.
func TestRiverWithoutTheThing(t *testing.T) {
	for _, s := range scenarios() {
		if s.noRiver == "" {
			continue
		}
		smoke(t, "| "+s.name+" | river | n/a: ", "-scenario", s.name, "-system", "river", "-wake", "poll")
	}
}

func TestStatCPU(t *testing.T) {
	line := "42 (postgres: a b) S 1 42 42 0 -1 4194560 100 200 0 0 7 3 50 40 20 0 1 0 1 1 1"
	for ended, want := range map[bool]time.Duration{false: 100 * time.Millisecond, true: time.Second} {
		if got, err := statCPU(line, ended); err != nil || got != want {
			t.Errorf("ended %v: %s, %v, want %s", ended, got, err, want)
		}
	}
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
