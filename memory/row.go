package memory

import (
	"time"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/engine/backend"
	"github.com/ubgo/workflow/journal"
)

// meta is what the backend keeps about a run beside its journal state.
type meta struct {
	seq      int64 // how many runs were made before it, and it
	leaseEnd time.Time
	node     string
	keepKey  bool
	library  bool
	madeBy   workflow.RunID // whose call or body made it
	keyUntil time.Time      // the end of that run, once it is pruned: the key lives as long after it
	source   string
	tick     time.Time
	queue    string
	priority int
	limits   []journal.LimitKey
	namedPin int                // the version and the generation limits come from;
	namedGen int                // 0 after a Move: the new version may name others
	reserved []journal.LimitKey // the library's own slots it was created with
	held     map[string]bool    // the limit keys whose slot the run holds
	blocked  string             // a full key it waits for
	offered  string             // the key a claim took it for a free slot of, until its admission
	recheck  time.Time          // when a blocked run is claimed again anyway (Admission.RecheckAt)
	outside  int                // the HeldOutside count of the blocked key at its refusal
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
