package enginetest_test

import (
	"bytes"
	"context"
	"errors"
	"log/slog"
	"os"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/engine"
	"github.com/ubgo/workflow/engine/backend"
	"github.com/ubgo/workflow/journal"
	"github.com/ubgo/workflow/sqlstore"
	"github.com/ubgo/workflow/sqlstore/enginetest"
)

// cutLog keeps an engine's log and tells seen of each line with the word.
type cutLog struct {
	mu   sync.Mutex
	b    bytes.Buffer
	word string
	seen chan struct{}
}

func (l *cutLog) Write(p []byte) (int, error) {
	l.mu.Lock()
	defer l.mu.Unlock()
	if strings.Contains(string(p), l.word) {
		select {
		case l.seen <- struct{}{}:
		default:
		}
	}
	return l.b.Write(p)
}

func (l *cutLog) String() string {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.b.String()
}

// manyLeft is how many children leftMany begins: more than a claim cancels in one
// transaction, twice over.
const manyLeft = 500

// slowCancels is a store on which, once slow, the children cannot be cancelled
// within a lease. A settle stops at the second run it writes, a child when any is
// left, until its time has run out. A claim is held at its second run for longer
// than it gives to such work, so it cancels one part, and for good at more runs
// than a part has.
type slowCancels struct {
	*sqlstore.Backend
	t      *testing.T
	leases shortLeases
	slow   atomic.Bool

	mu            sync.Mutex
	settle, claim underWay
	cut           bool // a settle was cut off: the claims are next
}

// underWay is a write under way on slowCancels.
type underWay struct {
	over <-chan struct{} // closed when its time has run out; nil: none is under way
	runs int             // it wrote
}

// onePart is more than a claim writes for one part of the children, and less than
// all of them.
const onePart = 300

func (b *slowCancels) Settle(ctx context.Context, l journal.Lease, s journal.Settlement) ([]journal.Change, error) {
	b.now(&b.settle, ctx.Done())
	defer b.now(&b.settle, nil)
	cs, err := b.Backend.Settle(ctx, l, s)
	if err != nil {
		b.mu.Lock()
		b.cut = true
		b.mu.Unlock()
	}
	return cs, err
}

func (b *slowCancels) Claim(ctx context.Context, r backend.ClaimRequest) ([]backend.Claimed, []journal.Change, error) {
	b.now(&b.claim, ctx.Done())
	defer b.now(&b.claim, nil)
	return b.Backend.Claim(ctx, r)
}

func (b *slowCancels) now(w *underWay, over <-chan struct{}) {
	b.mu.Lock()
	defer b.mu.Unlock()
	*w = underWay{over: over}
}

// before is told of each statement, and stops those that write a run.
func (b *slowCancels) before(q string) {
	if !b.slow.Load() || !strings.HasPrefix(q, "UPDATE ") || !strings.Contains(q, "runs SET flow") {
		return
	}
	b.mu.Lock()
	b.settle.runs++
	b.claim.runs++
	settle, claim, cut := b.settle, b.claim, b.cut
	b.mu.Unlock()
	switch {
	case settle.over != nil:
		if settle.runs > 1 {
			<-settle.over
		}
	case claim.over == nil || !cut:
	case claim.runs == 2: // one that only takes the parent on writes no second
		if err := b.leases.takenOver(b.t.Context(), 1100*time.Millisecond); err != nil && b.t.Context().Err() == nil { // no part begins after a second
			b.t.Errorf("the first part: %v", err)
		}
	case claim.runs > onePart:
		<-claim.over
	}
}

// leftMany starts a parent that begins manyLeft children no worker takes and then
// runs last, on slowCancels from the return of ready on. word is what log tells of.
// The engine it answers is the operator's: its store is never slow.
func leftMany(t *testing.T, word string, last func(ready func()) func(context.Context) (int, error)) (context.Context, *engine.Engine, workflow.Handle[int], *cutLog) {
	e := enginetest.PostgresOnly(t) // on SQLite a write that has begun is never cut short
	loc := e.Loc(t)
	healthy := e.Open(t, loc)
	be := &slowCancels{t: t, leases: newShortLeases(t, e)}
	f := faults{every: be.before}
	be.Backend = openFaulty(t, e, healthy, os.Getenv(enginetest.EnvPostgres), loc, &f).Backend()
	log := &cutLog{word: word, seen: make(chan struct{}, 1)}
	eng := engine.New(be, engine.Lease(6*time.Second), engine.Poll(50*time.Millisecond), engine.Logger(slog.New(slog.NewTextHandler(log, nil))))
	child := workflow.Define("kid", func(_ workflow.Ctx, i int) (int, error) { return i, nil })
	do := last(func() { be.slow.Store(true) })
	parent := workflow.Define("fan", func(ctx workflow.Ctx, n int) (int, error) {
		if _, err := workflow.Spawn(ctx, "kids", child, make([]int, n), workflow.CountsOnly()); err != nil {
			return 0, err
		}
		return workflow.Run(ctx, "last", do)
	})
	ctx, cancel := context.WithTimeout(t.Context(), 2*time.Minute)
	t.Cleanup(cancel)
	w := eng.Worker()
	if err := w.Register(parent); err != nil {
		t.Fatal(err)
	}
	go func() { _ = w.Start(ctx) }()
	h, err := parent.Start(ctx, eng, manyLeft)
	if err != nil {
		t.Fatal(err)
	}
	return ctx, engine.New(healthy.Backend()), h, log
}

// A running parent is cancelled, and to cancel its children takes longer than a
// lease: the end of its pass is cut off, and the claims after it cancel them
// part by part. Nobody has to do anything for that.
func TestACancelLongerThanALeaseEndsInParts(t *testing.T) {
	t.Parallel()
	in := make(chan struct{}, 1)
	ctx, eng, h, log := leftMany(t, "settle failed", func(ready func()) func(context.Context) (int, error) {
		return func(c context.Context) (int, error) {
			ready()
			in <- struct{}{}
			<-c.Done()
			return 0, c.Err()
		}
	})
	select {
	case <-in:
	case <-ctx.Done():
		t.Fatal("the parent never got to its last call")
	}
	if err := eng.Cancel(ctx, h.Ref()); err != nil {
		t.Fatal(err)
	}
	if _, err := h.Result(ctx); !errors.Is(err, workflow.ErrCancelled) {
		t.Fatalf("the cancelled parent: %v; log:\n%s", err, log)
	}
	select {
	case <-log.seen:
	default:
		t.Error("the cancel fitted into one lease: this test shows nothing")
	}
	if s := log.String(); strings.Contains(s, "may not be able to end") {
		t.Errorf("the log tells a person to act, and nobody has to:\n%s", s)
	}
}

// A parent that returns while its children are at work cancels them in the write
// that ends it. When that takes longer than a lease, the parent cannot end, and
// the log says why and what to do: with the children cancelled first, by
// CancelMatching, it ends with its own result.
func TestAParentThatCannotEndSaysWhatToDo(t *testing.T) {
	t.Parallel()
	ctx, eng, h, log := leftMany(t, "children_started="+strconv.Itoa(manyLeft), func(ready func()) func(context.Context) (int, error) {
		return func(context.Context) (int, error) { ready(); return 7, nil }
	})
	select {
	case <-log.seen:
	case <-ctx.Done():
		t.Fatalf("no line with the number of children; log:\n%s", log)
	}
	if s := log.String(); !strings.Contains(s, "Engine.CancelMatching") || !strings.Contains(s, "child_flows=[kid]") || !strings.Contains(s, "run="+string(h.Ref().ID)) {
		t.Errorf("the line lacks the run or the way out:\n%s", s)
	}
	if n, err := eng.CancelMatching(ctx, backend.RunQuery{Flow: "kid"}); err != nil || n != manyLeft {
		t.Errorf("cancelled %d children, %v", n, err)
	}
	if got, err := h.Result(ctx); err != nil || got != 7 {
		t.Fatalf("the parent answered %d, %v; log:\n%s", got, err, log)
	}
}
