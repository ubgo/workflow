package workflow

import (
	"fmt"
	"time"

	"github.com/ubgo/workflow/journal"
)

// reach marks a record reached (p.mu held).
func (p *pass) reach(key string) {
	if !p.reached[key] {
		p.reached[key] = true
		p.order = append(p.order, key)
	}
	if p.pending[key] {
		delete(p.pending, key)
		if len(p.pending) == 0 {
			p.cond.Broadcast()
		}
	}
}

// unreachedError names the earliest saved record the pass did not reach
// (p.mu held).
func (p *pass) unreachedError(what string) error {
	var first journal.Record
	for k := range p.pending {
		if r := p.recs[k]; first.Key == "" || r.Seq < first.Seq {
			first = r
		}
	}
	return fmt.Errorf("%w: %s saved call %s was not reached (%s)", ErrChanged, what, first.Key, howToBump)
}

// full reports whether the history is at its limit (p.mu held).
func (p *pass) full() bool {
	return len(p.recs) >= p.limits.Records || p.bytes >= p.limits.Bytes
}

// load reads the run's history into the pass.
func (p *pass) load(snap journal.Snapshot) {
	p.run.Declines = snap.Declines
	took := map[string]bool{}
	for _, r := range snap.Records {
		if r.Took != "" {
			took[r.Took] = true
		}
	}
	for _, r := range snap.Records {
		if r.Kind == journal.KindSignal {
			p.addSignal(r, took[r.Key])
			continue
		}
		p.recs[r.Key] = r
		p.seq = max(p.seq, r.Seq)
		p.pending[r.Key] = true
		p.bytes += int64(len(r.Output))
		if r.RunsOrWaits() && p.flowCall == "" {
			p.flowCall = r.Key
		}
	}
}

// put saves a record under the pass's lease and shows it to the observer.
func (p *pass) put(r journal.Record) error {
	if p.closed.Load() {
		return p.halt(journal.ErrLeaseLost)
	}
	if err := p.hostPanicked(); err != nil {
		return err
	}
	if p.req.Replay { // the code needs more than the history holds
		return p.halt(&journal.ReplayEnd{Key: r.Key, Kind: r.Kind})
	}
	if r.Codec == "" {
		r.Codec = p.codec.Name()
	}
	p.mu.Lock()
	if old, made := p.recs[r.Key]; (r.Kind == journal.KindRun && !made || r.Request != "" && old.Request != r.Request) && !r.ReadOnly && !r.NoEffect {
		if err := p.checkOwed(r.Key, r.Compensates, r.Request); err != nil {
			p.mu.Unlock()
			return p.halt(fmt.Errorf("%w: %w", ErrChanged, err))
		}
	}
	err := p.req.Journal.Put(p.store, p.req.Run, p.req.Lease, r)
	if err == nil {
		r.Input = nil
		p.bytes += int64(len(r.Output) - len(p.recs[r.Key].Output))
		mine := r // the store numbers records in the order they are put, as this does
		if mine.Seq = p.recs[r.Key].Seq; mine.Seq == 0 {
			p.seq++
			mine.Seq = p.seq
		}
		p.recs[r.Key] = mine
		p.moved = time.Now()
	}
	p.mu.Unlock()
	if err != nil {
		return p.halt(asStoreError(err))
	}
	if p.req.Observe != nil {
		r.Canon = nil
		p.req.Observe(Observed{
			Run:        p.req.Run,
			Pass:       p.req.Pass,
			Flow:       p.flow,
			Version:    p.version,
			Instance:   p.run.Instance,
			Generation: p.run.Generation,
			Attempt:    p.run.Attempt,
			Record:     r,
		})
		return p.hostPanicked()
	}
	return nil
}
