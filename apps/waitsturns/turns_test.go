// Package waitsturns plays package waits, and one test of package seedbank, on two states of the
// library in turns, on one machine, so that only the library differs.
package waitsturns

import (
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

func TestBesidePlain(t *testing.T) {
	turns(t, "false", "waits", "^TestWaits$/^(small|slots|two)$/^(same|handle|process)$")
}
func TestBesideRace(t *testing.T) {
	turns(t, "true", "waits", "^TestWaits$/^(small|slots|two)$/^(same|handle|process)$")
}
func TestCrowdPlain(t *testing.T) { turns(t, "false", "waits", "^TestWaits$/./^crowd$") }
func TestCrowdRace(t *testing.T)  { turns(t, "true", "waits", "^TestWaits$/./^crowd$") }
func TestSignalsPlain(t *testing.T) {
	turns(t, "false", "waits", "^TestWaits$/^signals$/^(same|handle|process)$")
}
func TestSignalsRace(t *testing.T) {
	turns(t, "true", "waits", "^TestWaits$/^signals$/^(same|handle|process)$")
}
func TestAlonePlain(t *testing.T) { turns(t, "false", "waits", "^TestWaits$/./^none$") }
func TestAloneRace(t *testing.T)  { turns(t, "true", "waits", "^TestWaits$/./^none$") }
func TestSeedRace(t *testing.T)   { turns(t, "true", "seedbank", "^TestTooFewOf200BuyersPay$") }

// turns does not fail when a play is red: the plays are read from what it prints.
func turns(t *testing.T, race, app, run string) {
	root, err := filepath.Abs("../..")
	if err != nil {
		t.Fatal(err)
	}
	states, dir := []string{"old", "new"}, t.TempDir()
	for _, s := range states {
		id, err := os.ReadFile(filepath.Join(root, "libs", s+".commit"))
		if err != nil {
			t.Fatal(err)
		}
		t.Logf("STATE %s %s", s, id)
		c := exec.Command("go", "test", "-c", "-race="+race, "-o", filepath.Join(dir, s), ".")
		c.Dir = filepath.Join(root, "apps", app)
		c.Env = append(os.Environ(), "GOWORK="+filepath.Join(root, "libs", s+".work"), "GOFLAGS=")
		if out, err := c.CombinedOutput(); err != nil {
			t.Fatalf("%s: %v\n%s", s, err, out)
		}
	}
	// A round that began is always played to its end, so both have as many plays.
	for start, round := time.Now(), 0; round < 40 && time.Since(start) < 42*time.Minute; round++ {
		for i := range states {
			s := states[(i+round)%len(states)]
			c := exec.Command(filepath.Join(dir, s), "-test.run="+run, "-test.count=1", "-test.v", "-test.timeout=10m")
			c.Dir = filepath.Join(root, "apps", app)
			if race == "false" {
				c.Env = append(os.Environ(), "WAITS_LONG=1")
			}
			began := time.Now()
			out, err := c.CombinedOutput()
			result := "green"
			if err != nil {
				result = "RED"
			}
			t.Logf("PLAY %s %s race=%s round=%d %s %.1fs", app, s, race, round, result, time.Since(began).Seconds())
			for _, l := range strings.Split(string(out), "\n") {
				if strings.HasPrefix(l, "WAITS") || strings.Contains(l, "a join took") || strings.Contains(l, "DATA RACE") ||
					err != nil && (strings.Contains(l, "_test.go:") || strings.Contains(l, "panic")) {
					t.Logf("%s %d %s", s, round, l)
				}
			}
		}
	}
}
