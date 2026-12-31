package backendtest

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"time"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/engine/backend"
	"github.com/ubgo/workflow/journal"
)

// invOperated is what one round knows of the changes an operator makes. Its fields are
// under the round's mu, but paused, which only the operations use.
type invOperated struct {
	started  map[int]workflow.RunID           // every run started, by N: a reset takes ended ones too
	keysOf   map[int][]string                 // by N: the limit keys its generations had
	resets   map[int]int                      // by N: odd while a reset of the run is under way
	children []workflow.RunID                 // the runs of the child flow that made a call
	failed   map[workflow.RunID]bool          // the runs that failed once, and were not resumed yet
	paused   *backend.PauseTarget             // what is paused now
	did      map[string]int                   // how often each operation changed something
	ends     map[invAttempt]int               // done notices of each attempt
	outs     map[invAttempt]map[string]string // by record key: the saved output
}

// invAttempt names an attempt: a call of it is saved once, and it ends once.
type invAttempt struct {
	run      workflow.RunID
	instance string
	attempt  int
}

func newInvOperated() invOperated {
	return invOperated{started: map[int]workflow.RunID{}, keysOf: map[int][]string{}, resets: map[int]int{},
		failed: map[workflow.RunID]bool{}, did: map[string]int{},
		ends: map[invAttempt]int{}, outs: map[invAttempt]map[string]string{}}
}

// count notes that an operation changed something, unless it was refused.
func (iw *invWorld) count(what string, err error) {
	if err != nil {
		return
	}
	iw.mu.Lock()
	defer iw.mu.Unlock()
	iw.did[what]++
}

// failsOnce answers an error the first time run asks: a fault in the code, which is
// gone when the run is resumed.
func (iw *invWorld) failsOnce(run workflow.RunID) error {
	iw.mu.Lock()
	defer iw.mu.Unlock()
	if _, was := iw.failed[run]; was {
		return nil
	}
	iw.failed[run] = true
	return errors.New("the first deploy of this flow has a fault")
}

// goesOnWith notes that run n goes on under another limit key: it is live there from
// now on, and under the old one until it ends, since the pass still has its slot.
func (iw *invWorld) goesOnWith(n int, key string) {
	iw.mu.Lock()
	defer iw.mu.Unlock()
	if !slices.Contains(iw.keysOf[n], key) {
		iw.keysOf[n] = append(iw.keysOf[n], key)
		iw.did["continued"]++
	}
	if _, ok := iw.live[key][n]; !ok {
		iw.live[key][n] = time.Now()
	}
}

// resumeSome resumes up to four runs that failed.
func (iw *invWorld) resumeSome(ctx context.Context) {
	iw.mu.Lock()
	var ids []workflow.RunID
	for id, waits := range iw.failed {
		if waits && len(ids) < 4 {
			ids = append(ids, id)
		}
	}
	iw.mu.Unlock()
	for _, id := range ids {
		iw.resume(ctx, id)
	}
}

// failedAsMeant reports whether a failed run is one that failsOnce made fail and nobody
// has resumed since. Any other failed run is a fault of the engine or the backend.
func (iw *invWorld) failedAsMeant(id workflow.RunID) bool {
	iw.mu.Lock()
	defer iw.mu.Unlock()
	return iw.failed[id]
}

// resume resumes a run whose body failed. The run may not have settled yet
// (ErrMisuse), and is then tried again later.
func (iw *invWorld) resume(ctx context.Context, id workflow.RunID) {
	err := iw.engs[0].Resume(ctx, workflow.RunRef{ID: id})
	switch {
	case err == nil || errors.Is(err, workflow.ErrRunEnded):
		iw.mu.Lock()
		iw.failed[id] = false
		if err == nil {
			iw.did["resumed"]++
		}
		iw.mu.Unlock()
	case !errors.Is(err, workflow.ErrMisuse) && ctx.Err() == nil:
		iw.failf("resume %s: %v", id, err)
	}
}

// resetOne starts a run again from its beginning: one of the test's, live or ended, or
// a child. The run counts as live from now on under every key it ever had, though it
// needs only the last: that can only raise the cap which bound allows.
func (iw *invWorld) resetOne(ctx context.Context) {
	iw.mu.Lock()
	if len(iw.children) > 0 && iw.rnd.Intn(3) == 0 {
		id := iw.children[iw.rnd.Intn(len(iw.children))]
		iw.mu.Unlock()
		iw.reset(ctx, id, "reset a child")
		return
	}
	var ns []int
	for n := range iw.started {
		ns = append(ns, n)
	}
	if len(ns) == 0 {
		iw.mu.Unlock()
		return
	}
	slices.Sort(ns) // the same choice for the same seed
	n := ns[iw.rnd.Intn(len(ns))]
	id := iw.started[n]
	iw.resets[n]++
	iw.ids[n] = id
	for _, k := range iw.keysOf[n] {
		if _, ok := iw.live[k][n]; !ok {
			iw.live[k][n] = time.Now()
		}
	}
	iw.mu.Unlock()
	iw.reset(ctx, id, "reset")
	iw.mu.Lock()
	iw.resets[n]++ // from now on a sweep may forget the run
	iw.mu.Unlock()
}

// reset resets a run, or is refused: a pass has it, it is cancelled, its key names a
// newer run, or its parent has used its result.
func (iw *invWorld) reset(ctx context.Context, id workflow.RunID, what string) {
	err := iw.engs[1].Reset(ctx, workflow.RunRef{ID: id}, journal.ResetRequest{From: journal.FromStart})
	if err == nil {
		iw.mu.Lock()
		iw.did[what]++
		iw.mu.Unlock()
		return
	}
	for _, ok := range []error{journal.ErrLeaseLost, workflow.ErrRunEnded, workflow.ErrExists, workflow.ErrMisuse} {
		if errors.Is(err, ok) {
			return
		}
	}
	if ctx.Err() == nil {
		iw.failf("%s %s: %v", what, id, err)
	}
}

// pauseOne pauses a flow or the queue, unless something is paused.
func (iw *invWorld) pauseOne(ctx context.Context) {
	if iw.paused != nil || !iw.be.Has(backend.CapPause) {
		return
	}
	ts := []backend.PauseTarget{{Flow: "inv"}, {Flow: "inv-child"}, {}}
	iw.mu.Lock()
	t := ts[iw.rnd.Intn(len(ts))]
	iw.did["paused"]++
	iw.mu.Unlock()
	iw.paused = &t
	if err := iw.engs[2].Pause(ctx, t); err != nil && ctx.Err() == nil {
		iw.failf("pause %v: %v", t, err)
	}
}

// unpause ends the pause there is.
func (iw *invWorld) unpause(ctx context.Context) {
	if iw.paused == nil {
		return
	}
	t := *iw.paused
	iw.paused = nil
	if err := iw.engs[0].Unpause(ctx, t); err != nil && ctx.Err() == nil {
		iw.failf("unpause %v: %v", t, err)
	}
}

// ended counts a run's end as done: an attempt has one.
func (o *invOperated) ended(a invAttempt) string {
	if o.ends[a]++; o.ends[a] > 1 {
		return fmt.Sprintf("run %s ended done %d times in attempt %d", a.run, o.ends[a], a.attempt)
	}
	return ""
}

// saved keeps the output of a call: an attempt has one for each.
func (o *invOperated) saved(a invAttempt, key, out string) string {
	if o.outs[a] == nil {
		o.outs[a] = map[string]string{}
	}
	prev, ok := o.outs[a][key]
	o.outs[a][key] = out
	if ok && prev != out {
		return fmt.Sprintf("run %s: the saved result of %s changed from %s to %s", a.run, key, prev, out)
	}
	return ""
}
