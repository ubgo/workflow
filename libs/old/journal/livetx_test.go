package journal_test

import (
	"context"
	"errors"
	"fmt"
	"testing"
	"time"

	"github.com/ubgo/workflow/journal"
)

// askedTable is a table with journal.LiveTx that notes each run it is asked for.
type askedTable struct {
	*memTable
	read  map[journal.RunID]bool
	asked int
	err   error
}

func (a *askedTable) Update(_ context.Context, fn func(journal.Tx) error) error { return fn(a) }

func (a *askedTable) Run(id journal.RunID) (*journal.RunState, error) {
	a.read[id] = true
	return a.memTable.Run(id)
}

func (a *askedTable) Live(ids []journal.RunID) ([]journal.RunID, error) {
	a.asked++
	var out []journal.RunID
	for _, id := range ids {
		if st := a.runs[id]; st != nil && !st.Status.Ended() {
			out = append(out, id)
		}
	}
	return out, a.err
}

// family is a waiting run whose Spawn made 100 children that are done, two that wait
// and a detached one that waits.
func family() *askedTable {
	a := &askedTable{memTable: &memTable{runs: map[journal.RunID]*journal.RunState{}}, read: map[journal.RunID]bool{}}
	parent := &journal.RunState{
		StateIdentity:   journal.StateIdentity{Run: "p", Flow: "f"},
		StateStanding:   journal.StateStanding{Status: journal.RunWaiting},
		StateGeneration: journal.StateGeneration{Instance: "i", Generation: 1},
	}
	a.runs["p"] = parent
	at := journal.Address{Instance: "i", Attempt: 1, Key: "all#0"}.String()
	add := func(id journal.RunID, s journal.RunStatus, detached bool) {
		parent.Children = append(parent.Children, journal.ChildLink{Run: id, Record: "all#0", Identity: string(id), Detached: detached})
		a.runs[id] = &journal.RunState{
			StateIdentity: journal.StateIdentity{Run: id, Flow: "kid"},
			StateStanding: journal.StateStanding{Status: s},
			StateFamily:   journal.StateFamily{Parent: &journal.Parent{Run: "p", Address: at}},
		}
	}
	add("live-1", journal.RunWaiting, false)
	for i := range 100 {
		add(journal.RunID(fmt.Sprintf("done-%d", i)), journal.RunDone, false)
	}
	add("live-2", journal.RunQueued, false)
	add("apart", journal.RunWaiting, true)
	return a
}

// A run that ends cancels its live children, and asks a table that can tell which
// those are only once: it reads none that ended.
func TestTheEndOfARunReadsNoEndedChild(t *testing.T) {
	a := family()
	if _, err := journal.NewStore(a, journal.StoreOptions{}).Cancel(context.Background(), "p", time.Unix(100, 0), false); err != nil {
		t.Fatal(err)
	}
	for id, want := range map[journal.RunID]journal.RunStatus{"p": journal.RunCancelled, "live-1": journal.RunCancelled, "live-2": journal.RunCancelled, "apart": journal.RunWaiting} {
		if got := a.runs[id].Status; got != want {
			t.Errorf("%s is %s, want %s", id, got, want)
		}
	}
	for id := range a.read {
		if a.runs[id].Status == journal.RunDone {
			t.Errorf("the end of the run read %s, which had ended", id)
		}
	}
	if a.asked != 1 {
		t.Errorf("the table was asked %d times which runs are live, want once", a.asked)
	}
}

// When the table cannot tell, the run does not end: its children would go on.
func TestTheEndOfARunNeedsTheAnswer(t *testing.T) {
	a := family()
	a.err = errors.New("the database is away")
	if _, err := journal.NewStore(a, journal.StoreOptions{}).Cancel(context.Background(), "p", time.Unix(100, 0), false); !errors.Is(err, a.err) {
		t.Fatalf("the cancel answered %v, want the table's error", err)
	}
}
