package memory

import (
	"time"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/engine/backend"
	"github.com/ubgo/workflow/journal"
)

// meta is what the backend keeps about a run beside its journal state.
type meta struct {
	seq      int64          // its place among the runs in the order they were made, from 1
	leaseEnd time.Time      // when the lease of its pass or its operator ends; zero: it has none that ends
	node     string         // the node of its last claim
	keepKey  bool           // the app's key names it also after its end
	library  bool           // the library made its key, which names it also after its end
	madeBy   workflow.RunID // whose call or body made it
	keyUntil time.Time      // the end of that run, once it is pruned: the key lives as long after it
	source   string         // who started it
	tick     time.Time      // the schedule tick that started it
	queue    string
	priority int

	// The limit keys it names, and the version and the generation they come from.
	// namedGen is 0 after a Move: the new version may name others.
	limits   []journal.LimitKey
	namedPin int
	namedGen int
	reserved []journal.LimitKey // the library's own slots it was created with
	held     map[string]bool    // the limit keys whose slot it holds

	// blocked is the full key it waits for, "" for none. recheck is when it is
	// claimed again anyway (Admission.AskAgainAt; zero: never), and outside the
	// HeldOutside count of the key at its refusal, which only an admission reads
	// again.
	blocked string
	recheck time.Time
	outside int
	offered string // the key a claim took it for a free slot of, until its admission
}

// row is a run's RunRow, for a caller to keep.
func (b *Backend) row(st *journal.RunState) backend.RunRow {
	m := b.meta[st.Run]
	r := backend.RunRow{
		ID:            st.Run,
		Flow:          st.Flow,
		Key:           st.Key,
		Status:        st.Status,
		Pin:           st.Pin,
		Version:       st.Version,
		PrevPin:       st.PrevPin,
		InputFP:       st.StartFP,
		KeyHash:       st.KeyHash,
		FirstInstance: st.FirstInstance,
		Instance:      st.Instance,
		Generation:    st.Generation,
		Attempt:       st.Attempt,
		Dry:           st.Dry,
		Labels:        st.Labels,
		DueAt:         st.DueAt,
		CancelAsked:   st.CancelAsked,
		BodyTries:     st.BodyTries,
		BodyDefinite:  st.BodyDefinite,
		BodyUnsure:    st.BodyUnsure,
		Declines:      st.Declines,
		NeedsKey:      st.NeedsKey,
		Waits:         st.Waits,
		Parent:        st.Parent,
		Output:        st.Output,
		OutputCodec:   st.OutputCodec,
		Err:           st.Err,
		Progress:      st.Progress,
		ProgressCodec: st.ProgressCodec,
		Records:       len(st.Calls) + len(st.Signals),
		Created:       st.Created,
		Ended:         st.Ended,
		ChangedBy:     st.ChangedBy,
	}
	if m != nil {
		r.KeepKey = m.keepKey
		r.LibraryKey = m.library
		r.Tick = m.tick
		r.Queue = m.queue
		r.Priority = m.priority
		r.Source = m.source
		if st.Status == journal.RunQueued {
			r.FullKey = m.blocked
		}
		if st.Status == journal.RunRunning {
			r.LeaseEnd, r.Node = m.leaseEnd, m.node
		}
	}
	return clone(r)
}
