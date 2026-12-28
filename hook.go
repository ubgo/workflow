package workflow

import (
	"context"
	"fmt"
	"time"

	"github.com/ubgo/workflow/journal"
)

// Host code inside the core (design 4.4, "Host code inside a pass"). This file
// is the one place a pass runs code the host gave it: the journal, the codec,
// the clock, the Observer and the Starter are wrapped here once, when the pass
// is made, and an Interceptor's next is made here; inlineRun.leased guards
// every lease from Begin to the write that ends it. Whatever that code does:
//
//   - a panic becomes a hookPanic: from then on the pass saves nothing, it
//     ends lost (the run is given back with every record saved so far kept,
//     settling nothing), and RunInline raises the panic again once the run is
//     given back, so the host sees its bug and the run's outcome is unchanged;
//   - an error keeps the meaning its interface gives it (a store error gives
//     the run back, a codec error is the codec's, a clock error a store
//     error);
//   - a second entry of next runs a body never and a call under the keys of
//     the first entry, so nothing is made twice under a new key;
//   - a block only holds the run: nothing runs in its place, and the pass's
//     lease and grace decide what happens to a call it holds up.
//
// An Interceptor's own panic is the call's failed try (4.2), under the same
// key; author code (actions, Run functions, the body) is not host code.

// hookPanic is a panic of host code during a pass.
type hookPanic struct {
	what string
	v    any
}

func (h hookPanic) Error() string {
	return fmt.Sprintf("workflow: host code panicked in %s: %v", h.what, h.v)
}

// host runs one piece of host code for the pass. Its panic is kept as the
// pass's hook panic, the first one winning, and returned as an error.
func (p *pass) host(what string, fn func() error) (err error) {
	defer func() {
		if v := recover(); v != nil {
			hp := hookPanic{what, v}
			p.hooked.CompareAndSwap(nil, &hp)
			err = hp
		}
	}()
	return fn()
}

// hostPanicked stops the pass once host code panicked: nothing more is saved.
func (p *pass) hostPanicked() error {
	if hp := p.hooked.Load(); hp != nil {
		return p.halt(*hp)
	}
	return nil
}

// guardHost wraps every host interface of the pass. It runs once, in newPass.
func (p *pass) guardHost() {
	if p.req.Journal != nil {
		p.req.Journal = hostJournal{p, p.req.Journal}
	}
	if k, ok := p.codec.(KeyHasher); ok {
		p.codec = hostHasher{hostCodec{p, p.codec}, k}
	} else {
		p.codec = hostCodec{p, p.codec}
	}
	if c := p.req.Clock; c != nil {
		p.req.Clock = func(ctx context.Context) (t time.Time, err error) {
			err = p.host("the clock", func() (e error) { t, e = c(ctx); return e })
			return t, err
		}
	}
	if o := p.req.Observe; o != nil {
		p.req.Observe = func(ob Observed) { _ = p.host("an Observer", func() error { o(ob); return nil }) }
	}
	if s := p.req.Starter; s != nil {
		h := hostStarter{p, s}
		if d, ok := s.(journal.Driver); ok {
			p.req.Starter = hostDriver{h, d}
		} else {
			p.req.Starter = h
		}
	}
}

// entry is what an Interceptor's next runs for one execution: a body is
// entered once in a pass, and each entry of a call keys its starts and sends
// as the first entry did.
func (p *pass) entry(cs *callState, body bool, fn func(context.Context) error) func(context.Context) error {
	entered := false
	return func(ctx context.Context) error {
		if entered && body { // a body entered again would make every saved call again at the next position, under new keys
			return Permanent(fmt.Errorf("%w: an Interceptor called next again for the body of run %s: a body runs once in a pass (retry a job with JobRetry)", ErrMisuse, p.req.Run))
		}
		entered = true
		if cs != nil {
			cs.again()
		}
		return fn(ctx)
	}
}

type hostJournal struct {
	p *pass
	j journal.Journal
}

func (h hostJournal) Snapshot(ctx context.Context, run RunID) (s journal.Snapshot, err error) {
	err = h.p.host("the journal's Snapshot", func() (e error) { s, e = h.j.Snapshot(ctx, run); return e })
	return s, err
}

func (h hostJournal) Put(ctx context.Context, run RunID, lease journal.Lease, recs ...journal.Record) error {
	return h.p.host("the journal's Put", func() error { return h.j.Put(ctx, run, lease, recs...) })
}

func (h hostJournal) Reset(ctx context.Context, run RunID, lease journal.Lease, req journal.ResetRequest) error {
	return h.p.host("the journal's Reset", func() error { return h.j.Reset(ctx, run, lease, req) })
}

func (h hostJournal) Deliver(ctx context.Context, run RunID, sig journal.Record) error {
	return h.p.host("the journal's Deliver", func() error { return h.j.Deliver(ctx, run, sig) })
}

func (h hostJournal) Input(ctx context.Context, run RunID, key string) (b []byte, err error) {
	err = h.p.host("the journal's Input", func() (e error) { b, e = h.j.Input(ctx, run, key); return e })
	return b, err
}

type hostCodec struct {
	p *pass
	c Codec
}

func (h hostCodec) Name() (n string) {
	_ = h.p.host("the codec's Name", func() error { n = h.c.Name(); return nil })
	return n
}

func (h hostCodec) Marshal(ctx context.Context, info CodecInfo, v any) (b []byte, err error) {
	err = h.p.host("the codec's Marshal", func() (e error) { b, e = h.c.Marshal(ctx, info, v); return e })
	return b, err
}

func (h hostCodec) Unmarshal(ctx context.Context, info CodecInfo, b []byte, v any) error {
	return h.p.host("the codec's Unmarshal", func() error { return h.c.Unmarshal(ctx, info, b, v) })
}

// hostHasher is a hostCodec over a codec that hashes.
type hostHasher struct {
	hostCodec
	k KeyHasher
}

func (h hostHasher) KeyHashID() (id string) {
	_ = h.p.host("the codec's KeyHashID", func() error { id = h.k.KeyHashID(); return nil })
	return id
}

func (h hostHasher) KeyHash(ctx context.Context, keyID string, b []byte) (out []byte, err error) {
	err = h.p.host("the codec's KeyHash", func() (e error) { out, e = h.k.KeyHash(ctx, keyID, b); return e })
	return out, err
}

type hostStarter struct {
	p *pass
	s journal.Starter
}

func (h hostStarter) StartChildren(ctx context.Context, req journal.SpawnRequest) error {
	return h.p.host("the Starter", func() error { return h.s.StartChildren(ctx, req) })
}

func (h hostStarter) CancelChild(ctx context.Context, child journal.ChildRef) error {
	return h.p.host("the Starter", func() error { return h.s.CancelChild(ctx, child) })
}

// hostDriver is a hostStarter over a Starter that drives children here.
type hostDriver struct {
	hostStarter
	d journal.Driver
}

func (h hostDriver) DriveChildren(ctx context.Context, req journal.SpawnRequest) error {
	return h.p.host("the Starter", func() error { return h.d.DriveChildren(ctx, req) })
}
