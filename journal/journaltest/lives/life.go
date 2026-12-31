package lives

import (
	"context"
	"maps"
	"math/rand"
	"slices"
	"strings"
	"testing"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/journal"
)

var bg = context.Background()

// Life is what one life did.
type Life struct {
	Log    []string          // what happened, line by line
	Faults map[string]string // each kind of fault: how it showed first
	Count  map[string]int    // how often each kind of fault, and each story, came
}

// Order is the life that seed names of the order run: a payment by a child, and
// a refund. The store must not know run yet.
func Order(t testing.TB, st journal.InlineStore, run workflow.RunID, seed int64) Life {
	m := &orderLife{
		t:     t,
		r:     rand.New(rand.NewSource(seed)),
		st:    st,
		id:    run,
		seed:  seed,
		bad:   map[string]string{},
		count: map[string]int{},
		backs: map[string]bool{},
	}
	m.live()
	return Life{m.log, m.bad, m.count}
}

// DeepOrder is the life that seed names of the order run, whose payment has a
// saga, children and generations of its own. The orders made in its place are
// named after it. The store must not know run yet.
func DeepOrder(t testing.TB, st journal.InlineStore, run workflow.RunID, seed int64) Life {
	g := &deepLife{
		t:     t,
		r:     rand.New(rand.NewSource(seed)),
		st:    st,
		first: run,
		order: run,
		seed:  seed,
		bad:   map[string]string{},
		n:     map[string]int{},
		nets:  map[string]string{},
	}
	g.live()
	return Life{g.log, g.bad, g.n}
}

// OrderStories and DeepOrderStories are what some life of a few hundred must
// have come to: without it, nothing was proven about that story.
var (
	OrderStories     = []string{"reset from the refund", "new order", "two resets in a row"}
	DeepOrderStories = []string{"~new order", "~by its way on", "~a late refund got no answer"}
)

// Tally adds up many lives. Its zero value is ready to use.
type Tally struct {
	faults map[string]string
	count  map[string]int
}

// Add counts a life. Of a kind of fault it keeps the shortest log.
func (s *Tally) Add(l Life) {
	if s.count == nil {
		s.faults, s.count = map[string]string{}, map[string]int{}
	}
	for k, n := range l.Count {
		s.count[k] += n
	}
	for k, how := range l.Faults {
		if was, ok := s.faults[k]; !ok || strings.Count(how, "\n") < strings.Count(was, "\n") {
			s.faults[k] = how
		}
	}
}

// Report fails the test for each kind of fault, and for each story that no life
// came to.
func (s *Tally) Report(t testing.TB, stories []string) {
	t.Helper()
	for _, story := range stories {
		if s.count[story] == 0 {
			t.Errorf("no life had %q, so nothing was proven about it", story)
		}
	}
	for _, story := range slices.Sorted(maps.Keys(s.count)) {
		t.Logf("%s: %d", story, s.count[story])
	}
	for _, kind := range slices.Sorted(maps.Keys(s.faults)) {
		t.Errorf("%s, %d times: %s", kind, s.count[kind], s.faults[kind])
	}
}
