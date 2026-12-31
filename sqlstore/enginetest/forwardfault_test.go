package enginetest_test

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"testing"
	"time"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/engine/backend"
	"github.com/ubgo/workflow/journal"
	"github.com/ubgo/workflow/sqlstore"
	"github.com/ubgo/workflow/sqlstore/enginetest"
)

// family is an order (o) that charged a card and called two packers: q runs, and p
// called two parcels: k failed with nobody knowing whether it shipped, and l runs.
// Its flow is its own, so that a claim for it meets no other family.
type family struct {
	ctx           context.Context
	flow          string
	o, p, q, k, l workflow.RunID
	lease         map[workflow.RunID]journal.Lease
	inst          map[workflow.RunID]string
}

func (f *family) claimFor(lease time.Duration) backend.ClaimRequest {
	return backend.ClaimRequest{Node: "n", Max: 10, Lease: lease, Flows: map[string]backend.ServedFlow{f.flow: {Versions: []backend.ServedVersion{{Version: 1, ContinueFrom: 1}}}}}
}

func (f *family) claim(b *sqlstore.Backend) error {
	got, _, err := b.Claim(f.ctx, f.claimFor(time.Hour))
	for _, c := range got {
		f.lease[c.Row.ID], f.inst[c.Row.ID] = c.Lease, c.Begun.Instance
	}
	return err
}

// call is a record of run id: a keyed request that is done, or a call of a child.
func (f *family) call(id workflow.RunID, r journal.Record) journal.Record {
	r.Attempt, r.Started, r.Action, r.Key = 1, time.Now(), r.ID, r.ID+"#0"
	if r.Kind == journal.KindDo {
		r.Status, r.Definite, r.Keyed, r.Request = journal.StatusDone, true, true, fmt.Sprintf("%s/%s", f.inst[id], r.ID)
	} else {
		r.Status = journal.StatusRunning
	}
	return r
}

func (f *family) refund() journal.Record {
	r := f.call(f.o, journal.Record{ID: "refund", Kind: journal.KindDo})
	r.Compensates = "charge#0"
	return r
}

// kids are the runs up's call sub#0 makes.
func (f *family) kids(up workflow.RunID, ids ...workflow.RunID) (runs []backend.NewRun) {
	for i, id := range ids {
		identity := fmt.Sprintf("%s/sub/%d", f.inst[up], i)
		runs = append(runs, backend.NewRun{ID: id, Instance: "i" + string(id), Flow: f.flow, Version: 1, Input: []byte(`1`), InputFP: "1", Codec: "json", Key: identity, LibraryKey: true, MadeBy: up, ParentLease: f.lease[up],
			Parent: &journal.Parent{Run: up, Identity: identity, Index: i, Size: len(ids), Detached: true, Address: journal.Address{Instance: f.inst[up], Attempt: 1, Key: "sub#0"}.String()}})
	}
	return runs
}

// newFamily makes one. With runs, k still runs.
func newFamily(t *testing.T, b *sqlstore.Backend, name string, runs bool) *family {
	t.Helper()
	id := func(s string) workflow.RunID { return workflow.RunID(name + s) }
	f := &family{ctx: context.Background(), flow: "f" + name, o: id("o"), p: id("p"), q: id("q"), k: id("k"), l: id("l"), lease: map[workflow.RunID]journal.Lease{}, inst: map[workflow.RunID]string{}}
	must := func(err error) {
		t.Helper()
		if err != nil {
			t.Fatalf("family %s: %v", name, err)
		}
	}
	make := func(runs ...backend.NewRun) { _, err := b.Create(f.ctx, runs...); must(err); must(f.claim(b)) }
	sub := journal.Record{ID: "sub", Kind: journal.KindSpawn, Detached: true}
	make(backend.NewRun{ID: f.o, Instance: "i" + string(f.o), Flow: f.flow, Version: 1, Input: []byte(`1`), InputFP: "1", Codec: "json"})
	must(b.Put(f.ctx, f.o, f.lease[f.o], f.call(f.o, journal.Record{ID: "charge", Kind: journal.KindDo}), f.call(f.o, sub)))
	make(f.kids(f.o, f.p, f.q)...)
	must(b.Put(f.ctx, f.p, f.lease[f.p], f.call(f.p, sub)))
	make(f.kids(f.p, f.k, f.l)...)
	ship := f.call(f.k, journal.Record{ID: "ship", Kind: journal.KindDo})
	ship.Status, ship.Definite = journal.StatusFailed, false
	must(b.Put(f.ctx, f.k, f.lease[f.k], ship))
	if runs {
		return f
	}
	_, err := b.Settle(f.ctx, f.lease[f.k], journal.Settlement{Run: f.k, Status: journal.RunFailed, Err: &journal.SavedError{Msg: "no van"}})
	must(err)
	return f
}

// views is everything the store keeps of the family, as text.
func (f *family) views(t *testing.T, b *sqlstore.Backend) string {
	t.Helper()
	var out []journal.View
	for _, id := range []workflow.RunID{f.o, f.p, f.q, f.k, f.l} {
		v, err := b.View(f.ctx, id)
		if err != nil {
			t.Fatal(err)
		}
		out = append(out, v)
	}
	s, err := json.Marshal(out)
	if err != nil {
		t.Fatal(err)
	}
	return string(s)
}

// TestAWriteWithABrokenStatement breaks each statement of a write in turn, in
// each way a statement breaks. The write must then answer an error and leave
// nothing behind, or be through as if nothing had broken; a read that broke is
// never taken for one that found nothing, so what the forward rule refuses stays
// refused (design 4.7). The same write, asked again of a healthy database, has
// the answer it would have had.
func TestAWriteWithABrokenStatement(t *testing.T) {
	refund := func(t *testing.T, b *sqlstore.Backend, f *family) {
		t.Helper()
		if err := b.Put(f.ctx, f.o, f.lease[f.o], f.refund()); err != nil {
			t.Fatal(err)
		}
	}
	hold := func(t *testing.T, b *sqlstore.Backend, f *family) {
		t.Helper()
		l, err := b.AcquireForOperator(f.ctx, f.k)
		if err != nil {
			t.Fatal(err)
		}
		f.lease[f.k] = l
	}
	reset := func(b *sqlstore.Backend, f *family) error {
		_, err := b.Reset(f.ctx, f.k, f.lease[f.k], journal.ResetRequest{From: journal.FromStart})
		return err
	}
	resume := func(b *sqlstore.Backend, f *family) error { _, err := b.Resume(f.ctx, f.k); return err }
	settle := func(b *sqlstore.Backend, f *family) error {
		_, err := b.Settle(f.ctx, f.lease[f.p], journal.Settlement{Run: f.p, Status: journal.RunDone, Output: []byte(`1`)})
		return err
	}
	// next is the packer's next attempt, which has called its parcels and not made them yet.
	next := func(t *testing.T, b *sqlstore.Backend, f *family) {
		t.Helper()
		_, err := b.Settle(f.ctx, f.lease[f.p], journal.Settlement{Run: f.p, Status: journal.RunFailed, Err: &journal.SavedError{Msg: "torn"}})
		if err == nil {
			f.lease[f.p], err = b.AcquireForOperator(f.ctx, f.p)
		}
		if err == nil {
			_, err = b.Reset(f.ctx, f.p, f.lease[f.p], journal.ResetRequest{From: journal.FromStart})
		}
		if err == nil {
			err = f.claim(b)
		}
		if err == nil {
			sub := f.call(f.p, journal.Record{ID: "sub", Kind: journal.KindSpawn, Detached: true})
			sub.Attempt = 2
			err = b.Put(f.ctx, f.p, f.lease[f.p], sub)
		}
		if v, _ := b.View(f.ctx, f.k); err == nil && v.Status == journal.RunRunning { // asked to stop, it gives back what it paid
			void := f.call(f.k, journal.Record{ID: "void", Kind: journal.KindDo})
			void.Compensates = "van#0"
			err = b.Put(f.ctx, f.k, f.lease[f.k], f.call(f.k, journal.Record{ID: "van", Kind: journal.KindDo}), void)
			if err == nil {
				_, err = b.Settle(f.ctx, f.lease[f.k], journal.Settlement{Run: f.k, Status: journal.RunCancelled})
			}
		}
		if err == nil {
			_, err = b.Settle(f.ctx, f.lease[f.l], journal.Settlement{Run: f.l, Status: journal.RunCancelled})
		}
		if err != nil {
			t.Fatal(err)
		}
	}
	again := func(b *sqlstore.Backend, f *family) error {
		runs := f.kids(f.p, f.k, f.l)
		for i := range runs {
			runs[i].Parent.Address = journal.Address{Instance: f.inst[f.p], Attempt: 2, Key: "sub#0"}.String()
		}
		_, err := b.Create(f.ctx, runs...)
		return err
	}
	for _, c := range []struct {
		name    string
		before  []func(*testing.T, *sqlstore.Backend, *family)
		do      func(*sqlstore.Backend, *family) error
		refused bool
	}{
		{"reset", []func(*testing.T, *sqlstore.Backend, *family){hold}, reset, false},
		{"reset after a refund", []func(*testing.T, *sqlstore.Backend, *family){refund, hold}, reset, true},
		{"resume", nil, resume, false},
		{"resume after a refund", []func(*testing.T, *sqlstore.Backend, *family){refund}, resume, true},
		{"start again", []func(*testing.T, *sqlstore.Backend, *family){next}, again, false},
		{gaveBack, []func(*testing.T, *sqlstore.Backend, *family){next}, again, true},
		{"refund", nil, func(b *sqlstore.Backend, f *family) error { return b.Put(f.ctx, f.o, f.lease[f.o], f.refund()) }, false},
		{"end", nil, settle, false},
		{"cancel", nil, func(b *sqlstore.Backend, f *family) error { _, err := b.Cancel(f.ctx, f.k); return err }, false},
		{"claim", []func(*testing.T, *sqlstore.Backend, *family){func(t *testing.T, b *sqlstore.Backend, f *family) {
			if err := resume(b, f); err != nil {
				t.Fatal(err)
			}
		}}, func(b *sqlstore.Backend, f *family) error {
			got, _, err := b.Claim(f.ctx, f.claimFor(time.Hour))
			if err == nil && len(got) != 1 {
				err = fmt.Errorf("%w: claimed %d runs, want the one that is due", errNothing, len(got))
			}
			return err
		}, false},
	} {
		t.Run(c.name, func(t *testing.T) {
			t.Parallel()
			enginetest.Each(t, func(t *testing.T, e enginetest.Engine) {
				loc := e.Loc(t)
				healthy := e.Open(t, loc)
				good := healthy.Backend()
				dsn := loc + "?_pragma=busy_timeout(20000)&_pragma=journal_mode(WAL)"
				if e.Name == "postgres" {
					dsn = os.Getenv(enginetest.EnvPostgres)
				}
				var fl faults
				bad := openFaulty(t, e, healthy, dsn, loc, &fl).Backend()
				broke, passed := 0, map[string]bool{}
				for _, how := range []string{notRun, cutShort, oneRow, lostWord} {
					for at := 1; ; at++ {
						f := newFamily(t, good, fmt.Sprintf("%s%d", how[:1]+how[len(how)-1:], at), c.name == gaveBack)
						for _, fn := range c.before {
							fn(t, good, f)
						}
						was := f.views(t, good)
						fl.arm(at, how)
						err := c.do(bad, f)
						hit := fl.off()
						now := f.views(t, good)
						where := fmt.Sprintf("statement %d %s (%.90s)", at, how, hit)
						lost := how == lostWord && hit == "COMMIT"
						switch {
						case c.refused && err == nil:
							t.Errorf("%s: let through", where)
						case c.refused && hit == "" && !errors.As(err, new(*journal.ForwardError)):
							t.Errorf("nothing broke: %v, want it refused", err)
						case !c.refused && hit == "" && err != nil:
							t.Errorf("nothing broke: %v", err)
						case err != nil && now != was && !(lost && !c.refused):
							t.Errorf("%s: %v, and it left something behind:\nwas %s\nnow %s", where, err, was, now)
						case err == nil && now == was:
							t.Errorf("%s: no error, and nothing was written", where)
						case err != nil && hit != "" && !errors.Is(err, errDatabase) && !errors.As(err, new(*journal.ForwardError)):
							t.Errorf("%s: the caller is told %v", where, err)
						case err == nil && hit != "" && how != oneRow: // a read of one row does not ask whether another comes
							t.Errorf("%s: the write went on", where)
						case err == nil && hit != "":
							passed[fmt.Sprintf("%.60s", hit)] = true
						}
						if hit == "" {
							break
						}
						broke++
						if err != nil && !lost {
							err := c.do(good, f)
							if c.refused != errors.As(err, new(*journal.ForwardError)) || !c.refused && err != nil {
								t.Errorf("%s, then asked again: %v", where, err)
							}
						}
						if t.Failed() {
							return
						}
					}
				}
				t.Logf("%d broken statements; let pass: %v", broke, passed)
			})
		})
	}
}

var errNothing = errors.New("nothing")

// gaveBack is the start of a child whose last attempt gave something back.
const gaveBack = "start again after its own refund"
