package backend_test

import (
	"fmt"
	"slices"
	"testing"
	"time"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/engine/backend"
)

// serves is a node with a body of each version.
func serves(vs ...backend.ServedVersion) backend.ServedFlow {
	return backend.ServedFlow{Versions: vs}
}

func TestLiveNode(t *testing.T) {
	now := time.Date(2027, 1, 2, 3, 4, 5, 0, time.UTC)
	for name, c := range map[string]struct {
		ago, within time.Duration
		want        bool
	}{
		"just seen":         {0, time.Minute, true},
		"at the very end":   {time.Minute, time.Minute, true},
		"a moment too late": {time.Minute + 1, time.Minute, false},
		"no window":         {time.Hour, 0, true},
	} {
		if got := backend.LiveNode(now.Add(-c.ago), now, c.within); got != c.want {
			t.Errorf("%s: %v", name, got)
		}
	}
}

func TestFleetVersion(t *testing.T) {
	v1, v2, v3 := backend.ServedVersion{Version: 1}, backend.ServedVersion{Version: 2}, backend.ServedVersion{Version: 3}
	for name, c := range map[string]struct {
		live []backend.ServedFlow
		want int
	}{
		"no node":                            {nil, 0},
		"one node":                           {[]backend.ServedFlow{serves(v3, v1)}, 3},
		"the new one waits for the old node": {[]backend.ServedFlow{serves(v1, v2), serves(v1)}, 1},
		"they share none":                    {[]backend.ServedFlow{serves(v1), serves(v2)}, 0},
		"a body that upgrades counts":        {[]backend.ServedFlow{serves(backend.ServedVersion{Version: 2, UpgradeFrom: 1}), serves(v1)}, 1},
	} {
		if got := backend.FleetVersion(c.live); got != c.want {
			t.Errorf("%s: %d, want %d", name, got, c.want)
		}
	}
}

func TestContinueFrom(t *testing.T) {
	from := func(n int) backend.ServedFlow { return serves(backend.ServedVersion{Version: 3, ContinueFrom: n}) }
	old := serves(backend.ServedVersion{Version: 1, ContinueFrom: 9})
	for name, c := range map[string]struct {
		live []backend.ServedFlow
		want int
	}{
		"nobody serves it":        {[]backend.ServedFlow{old}, 0},
		"every body must take it": {[]backend.ServedFlow{from(1), old, from(2)}, 2},
		"one declares none":       {[]backend.ServedFlow{from(1), from(0), from(2)}, 0},
	} {
		if got := backend.ContinueFrom(c.live, 3); got != c.want {
			t.Errorf("%s: %d, want %d", name, got, c.want)
		}
	}
}

// The places are fixed: another sum would move runs from one side of a ramp to
// the other between two releases.
func TestRampShare(t *testing.T) {
	for id, want := range map[workflow.RunID]int{"": 61, "a": 20, "run-42": 47} {
		if got := backend.RampShare(id); got != want {
			t.Errorf("%q is at %d, want %d", id, got, want)
		}
	}
	counts := [10]int{}
	for i := range 10_000 {
		counts[backend.RampShare(workflow.RunID(fmt.Sprint("run-", i)))/10]++
	}
	if low := slices.Min(counts[:]); low < 700 {
		t.Errorf("a tenth of the places got %d of 10,000 runs, want about 1,000: %v", low, counts)
	}
}

func TestVersionFor(t *testing.T) {
	const id = "run-42" // its place is 47
	for name, c := range map[string]struct {
		set  backend.FlowVersions
		want int
	}{
		"no ramp":          {backend.FlowVersions{Current: 1, RampPct: 100}, 1},
		"inside the ramp":  {backend.FlowVersions{Current: 1, Ramp: 2, RampPct: 48}, 2},
		"outside the ramp": {backend.FlowVersions{Current: 1, Ramp: 2, RampPct: 47}, 1},
		"an ended ramp":    {backend.FlowVersions{Current: 1, Ramp: 2}, 1},
	} {
		if got := c.set.VersionFor(id); got != c.want {
			t.Errorf("%s: %d, want %d", name, got, c.want)
		}
	}
}

func TestVersionLogKeepsTheLast(t *testing.T) {
	var log []backend.VersionChange
	for i := range 103 {
		log = backend.LogVersion(log, backend.VersionChange{Current: i})
	}
	if len(log) != 100 || log[0].Current != 3 || log[99].Current != 102 {
		t.Errorf("the log has %d changes, from %+v on, want the last 100 of 103", len(log), log[0])
	}
}

// Two runs a worker can open alike have the same needs, whatever the order in
// which the keys were missed, and also when the hash key was one of them.
func TestNeedsAndOpens(t *testing.T) {
	for name, c := range map[string]struct {
		hash  string
		keys  []string
		needs []string
	}{
		"nothing":                   {"sha256", nil, nil},
		"a run that says no scheme": {"", nil, nil},
		"a scheme nobody knows":     {"md5", nil, nil},
		"a hash key":                {"hmac-sha256/k1", nil, []string{"hash:k1"}},
		"in one order":              {"hmac-sha256/k1", []string{"seal:s1", "codec:x"}, []string{"codec:x", "hash:k1", "seal:s1"}},
		"each once":                 {"hmac-sha256/k1", []string{"hash:k1"}, []string{"hash:k1"}},
		"an empty text is no need":  {"sha256", []string{""}, []string{}},
	} {
		if got := backend.Needs(c.hash, c.keys); !slices.Equal(got, c.needs) {
			t.Errorf("%s: %q, want %q", name, got, c.needs)
		}
	}
	keys := []string{"seal:s1", "codec:x"}
	_ = backend.Needs("hmac-sha256/k1", keys)
	if keys[0] != "seal:s1" {
		t.Error("the run's own list was sorted")
	}
	has := []string{"codec:json", "hash:k1", "seal:s1"}
	holds := func(need string) bool { return slices.Contains(has, need) }
	for want, needs := range map[bool][]string{true: {"hash:k1", "seal:s1"}, false: {"hash:k1", "seal:s2"}} {
		if backend.Opens(holds, needs) != want {
			t.Errorf("a worker that holds %q opens %q: %v", has, needs, !want)
		}
	}
	if !backend.Opens(nil, nil) || backend.Opens(nil, []string{"hash:k1"}) {
		t.Error("a worker that holds nothing opens the runs that need nothing, and no other")
	}
	backend.Opens(func(need string) bool { t.Errorf("asked for %q of a run that needs nothing", need); return true }, nil)
}

func TestReservedLimit(t *testing.T) {
	for key, want := range map[string]bool{"~schedule/report/nightly": true, "customer/7": false, "a~b": false, "": false} {
		if backend.ReservedLimit(key) != want {
			t.Errorf("%q: %v", key, !want)
		}
	}
}
