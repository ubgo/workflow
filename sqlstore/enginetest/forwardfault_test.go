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
	served := backend.ServedFlow{Versions: []backend.ServedVersion{{Version: 1, ContinueFrom: 1}}}
	return backend.ClaimRequest{Node: "n", Max: 10, Lease: lease, Flows: map[string]backend.ServedFlow{f.flow: served}}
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
		runs = append(runs, backend.NewRun{
			ID:          id,
			Instance:    "i" + string(id),
			Flow:        f.flow,
			Version:     1,
			Input:       []byte(`1`),
			InputFP:     "1",
			Codec:       "json",
			Key:         identity,
			LibraryKey:  true,
			MadeBy:      up,
			ParentLease: f.lease[up],
			Parent: &journal.Parent{
				Run:      up,
				Identity: identity,
				Index:    i,
				Size:     len(ids),
				Detached: true,
				Address:  journal.Address{Instance: f.inst[up], Attempt: 1, Key: "sub#0"}.String(),
			},
		})
	}
	return runs
}

// newFamily makes one. With runs, k still runs.
func newFamily(t *testing.T, b *sqlstore.Backend, name string, runs bool) *family {
	t.Helper()
	id := func(s string) workflow.RunID { return workflow.RunID(name + s) }
	f := &family{
		ctx:   context.Background(),
		flow:  "f" + name,
		o:     id("o"),
		p:     id("p"),
		q:     id("q"),
		k:     id("k"),
		l:     id("l"),
		lease: map[workflow.RunID]journal.Lease{},
		inst:  map[workflow.RunID]string{},
	}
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

// mustPrepare fails the test when a step that prepares a write went wrong.
func mustPrepare(t *testing.T, err error) {
	t.Helper()
	if err != nil {
		t.Fatal(err)
	}
}

// paysBack records that the order gives its charge back.
func (f *family) paysBack(t *testing.T, b *sqlstore.Backend) {
	t.Helper()
	mustPrepare(t, b.Put(f.ctx, f.o, f.lease[f.o], f.refund()))
}

// holdFailed takes the operator's lease of the failed parcel.
func (f *family) holdFailed(t *testing.T, b *sqlstore.Backend) {
	t.Helper()
	l, err := b.AcquireForOperator(f.ctx, f.k)
	mustPrepare(t, err)
	f.lease[f.k] = l
}

// callAgain brings the packer to its next attempt, which has called its parcels
// and not made them yet.
func (f *family) callAgain(t *testing.T, b *sqlstore.Backend) {
	t.Helper()
	_, err := b.Settle(f.ctx, f.lease[f.p], journal.Settlement{Run: f.p, Status: journal.RunFailed, Err: &journal.SavedError{Msg: "torn"}})
	mustPrepare(t, err)
	f.lease[f.p], err = b.AcquireForOperator(f.ctx, f.p)
	mustPrepare(t, err)
	_, err = b.Reset(f.ctx, f.p, f.lease[f.p], journal.ResetRequest{From: journal.FromStart})
	mustPrepare(t, err)
	mustPrepare(t, f.claim(b))
	sub := f.call(f.p, journal.Record{ID: "sub", Kind: journal.KindSpawn, Detached: true})
	sub.Attempt = 2
	mustPrepare(t, b.Put(f.ctx, f.p, f.lease[f.p], sub))
	if v, _ := b.View(f.ctx, f.k); v.Status == journal.RunRunning {
		f.stopAndRefund(t, b)
	}
	_, err = b.Settle(f.ctx, f.lease[f.l], journal.Settlement{Run: f.l, Status: journal.RunCancelled})
	mustPrepare(t, err)
}

// stopAndRefund ends the running parcel, which was asked to stop: it gives back
// what it paid.
func (f *family) stopAndRefund(t *testing.T, b *sqlstore.Backend) {
	t.Helper()
	void := f.call(f.k, journal.Record{ID: "void", Kind: journal.KindDo})
	void.Compensates = "van#0"
	mustPrepare(t, b.Put(f.ctx, f.k, f.lease[f.k], f.call(f.k, journal.Record{ID: "van", Kind: journal.KindDo}), void))
	_, err := b.Settle(f.ctx, f.lease[f.k], journal.Settlement{Run: f.k, Status: journal.RunCancelled})
	mustPrepare(t, err)
}

// resumed resumes the failed parcel, so that it is due.
func (f *family) resumed(t *testing.T, b *sqlstore.Backend) {
	t.Helper()
	mustPrepare(t, f.resume(b))
}

func (f *family) reset(b *sqlstore.Backend) error {
	_, err := b.Reset(f.ctx, f.k, f.lease[f.k], journal.ResetRequest{From: journal.FromStart})
	return err
}

func (f *family) resume(b *sqlstore.Backend) error {
	_, err := b.Resume(f.ctx, f.k)
	return err
}

// startAgain makes the parcels of the packer's second attempt.
func (f *family) startAgain(b *sqlstore.Backend) error {
	runs := f.kids(f.p, f.k, f.l)
	for i := range runs {
		runs[i].Parent.Address = journal.Address{Instance: f.inst[f.p], Attempt: 2, Key: "sub#0"}.String()
	}
	_, err := b.Create(f.ctx, runs...)
	return err
}

func (f *family) saveRefund(b *sqlstore.Backend) error {
	return b.Put(f.ctx, f.o, f.lease[f.o], f.refund())
}

// endPacker ends the packer done.
func (f *family) endPacker(b *sqlstore.Backend) error {
	_, err := b.Settle(f.ctx, f.lease[f.p], journal.Settlement{Run: f.p, Status: journal.RunDone, Output: []byte(`1`)})
	return err
}

func (f *family) cancel(b *sqlstore.Backend) error {
	_, err := b.Cancel(f.ctx, f.k)
	return err
}

// claimDue claims the one run that is due.
func (f *family) claimDue(b *sqlstore.Backend) error {
	got, _, err := b.Claim(f.ctx, f.claimFor(time.Hour))
	if err == nil && len(got) != 1 {
		err = fmt.Errorf("%w: claimed %d runs, want the one that is due", errNothing, len(got))
	}
	return err
}

// familyWrite is a write on a family, what stands before it, and whether the
// forward rule refuses it.
type familyWrite struct {
	name    string
	before  []func(*family, *testing.T, *sqlstore.Backend)
	do      func(*family, *sqlstore.Backend) error
	refused bool
}

func familyWrites() []familyWrite {
	type steps = []func(*family, *testing.T, *sqlstore.Backend)
	return []familyWrite{
		{"reset", steps{(*family).holdFailed}, (*family).reset, false},
		{"reset after a refund", steps{(*family).paysBack, (*family).holdFailed}, (*family).reset, true},
		{"resume", nil, (*family).resume, false},
		{"resume after a refund", steps{(*family).paysBack}, (*family).resume, true},
		{"start again", steps{(*family).callAgain}, (*family).startAgain, false},
		{gaveBack, steps{(*family).callAgain}, (*family).startAgain, true},
		{"refund", nil, (*family).saveRefund, false},
		{"end", nil, (*family).endPacker, false},
		{"cancel", nil, (*family).cancel, false},
		{"claim", steps{(*family).resumed}, (*family).claimDue, false},
	}
}

// brokenWrite is one try of a write, whose at-th statement breaks.
type brokenWrite struct {
	familyWrite
	at       int
	how      string // the way it breaks
	hit      string // the statement that broke; none when the write has fewer
	err      error  // what the write answered
	was, now string // what the store kept of the family before it and after
}

func (w brokenWrite) String() string {
	return fmt.Sprintf("statement %d %s (%.90s)", w.at, w.how, w.hit)
}

// answerLost reports whether the write was committed and only the word of it lost.
func (w brokenWrite) answerLost() bool { return w.how == lostWord && w.hit == "COMMIT" }

// check fails the test when the write is neither refused with nothing left behind
// nor through as if nothing had broken.
func (w brokenWrite) check(t *testing.T) {
	t.Helper()
	forward := errors.As(w.err, new(*journal.ForwardError))
	switch {
	case w.refused && w.err == nil:
		t.Errorf("%s: let through", w)
	case w.refused && w.hit == "" && !forward:
		t.Errorf("nothing broke: %v, want it refused", w.err)
	case !w.refused && w.hit == "" && w.err != nil:
		t.Errorf("nothing broke: %v", w.err)
	case w.err != nil && w.now != w.was && !(w.answerLost() && !w.refused):
		t.Errorf("%s: %v, and it left something behind:\nwas %s\nnow %s", w, w.err, w.was, w.now)
	case w.err == nil && w.now == w.was:
		t.Errorf("%s: no error, and nothing was written", w)
	case w.err != nil && w.hit != "" && !errors.Is(w.err, errDatabase) && !forward:
		t.Errorf("%s: the caller is told %v", w, w.err)
	case w.err == nil && w.hit != "" && w.how != oneRow: // a read of one row does not ask whether another comes
		t.Errorf("%s: the write went on", w)
	}
}

// statementBreaker breaks the statements of one write, each on a family of its own.
type statementBreaker struct {
	familyWrite
	good, bad *sqlstore.Backend // of one database; the statements of bad break
	faults    faults
	broke     int
	hits      map[string]bool // the statements that broke, a BEGIN and a COMMIT among them
	passed    map[string]bool // the broken statements the write went on after
}

func newStatementBreaker(t *testing.T, e enginetest.Engine, w familyWrite) *statementBreaker {
	t.Helper()
	loc := e.Loc(t)
	healthy := e.Open(t, loc)
	b := &statementBreaker{familyWrite: w, good: healthy.Backend(), hits: map[string]bool{}, passed: map[string]bool{}}
	dsn := loc + "?_pragma=busy_timeout(20000)&_pragma=journal_mode(WAL)"
	if e.Name == "postgres" {
		dsn = os.Getenv(enginetest.EnvPostgres)
	}
	b.bad = openFaulty(t, e, healthy, dsn, loc, &b.faults).Backend()
	return b
}

// breakOne does the write with its at-th statement broken, and checks it. It
// reports whether the write has that many statements.
func (b *statementBreaker) breakOne(t *testing.T, at int, how string) bool {
	t.Helper()
	f := newFamily(t, b.good, fmt.Sprintf("%s%d", how[:1]+how[len(how)-1:], at), b.name == gaveBack)
	for _, step := range b.before {
		step(f, t, b.good)
	}
	w := brokenWrite{familyWrite: b.familyWrite, at: at, how: how, was: f.views(t, b.good)}
	b.faults.arm(at, how)
	w.err = b.do(f, b.bad)
	w.hit = b.faults.off()
	w.now = f.views(t, b.good)
	w.check(t)
	if w.hit == "" {
		return false
	}
	b.broke++
	b.hits[w.hit] = true
	if w.err == nil {
		b.passed[fmt.Sprintf("%.60s", w.hit)] = true
	} else if !w.answerLost() {
		b.askAgain(t, f, w)
	}
	return true
}

// askAgain does the write once more, on a healthy database: it has the answer it
// would have had.
func (b *statementBreaker) askAgain(t *testing.T, f *family, w brokenWrite) {
	t.Helper()
	err := b.do(f, b.good)
	if b.refused != errors.As(err, new(*journal.ForwardError)) || !b.refused && err != nil {
		t.Errorf("%s, then asked again: %v", w, err)
	}
}

// brokeBothEnds fails the test when the write never met a broken BEGIN, or a broken
// COMMIT where it has one: then it went round the driver that breaks them.
func (b *statementBreaker) brokeBothEnds(t *testing.T) {
	t.Helper()
	if !b.hits["BEGIN"] {
		t.Error("no BEGIN broke: this shows nothing")
	}
	if !b.refused && !b.hits["COMMIT"] {
		t.Error("no COMMIT broke: this shows nothing of a lost answer")
	}
}

// TestAWriteWithABrokenStatement breaks each statement of a write in turn, in
// each way a statement breaks. The write then answers an error and leaves nothing
// behind, or is through as if nothing had broken. A read that broke is never taken
// for one that found nothing: what the forward rule refuses stays refused.
func TestAWriteWithABrokenStatement(t *testing.T) {
	for _, w := range familyWrites() {
		t.Run(w.name, func(t *testing.T) {
			t.Parallel()
			enginetest.Each(t, func(t *testing.T, e enginetest.Engine) {
				b := newStatementBreaker(t, e, w)
				for _, how := range []string{notRun, cutShort, oneRow, lostWord} {
					for at := 1; b.breakOne(t, at, how); at++ {
						if t.Failed() {
							return
						}
					}
				}
				t.Logf("%d broken statements; let pass: %v", b.broke, b.passed)
				b.brokeBothEnds(t)
			})
		})
	}
}

var errNothing = errors.New("nothing")

// gaveBack is the start of a child whose last attempt gave something back.
const gaveBack = "start again after its own refund"
