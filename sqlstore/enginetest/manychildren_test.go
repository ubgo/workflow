package enginetest_test

import (
	"bytes"
	"context"
	"errors"
	"log/slog"
	"os"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/engine"
	"github.com/ubgo/workflow/engine/backend"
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

// leftMany starts a parent that begins 2,500 children no worker takes and then
// runs last, on a database so slow, from the return of ready on, that one write
// cannot cancel them all within a lease. word is what log tells of.
func leftMany(t *testing.T, word string, last func(ready func()) func(context.Context) (int, error)) (context.Context, *engine.Engine, workflow.Handle[int], *cutLog) {
	const n = 2500
	e := pgOnly(t) // on SQLite a write that has begun is never cut short
	loc := e.Loc(t)
	healthy := e.Open(t, loc)
	slow := make(chan struct{})
	f := faults{every: func(q string) {
		select {
		case <-slow:
			if strings.HasPrefix(q, "UPDATE ") && strings.Contains(q, "runs SET flow") {
				<-time.After(time.Millisecond)
			}
		default:
		}
	}}
	log := &cutLog{word: word, seen: make(chan struct{}, 1)}
	eng := engine.New(openFaulty(t, e, healthy, os.Getenv(enginetest.EnvPostgres), loc, &f).Backend(),
		engine.Lease(4*time.Second), engine.Poll(50*time.Millisecond), engine.Logger(slog.New(slog.NewTextHandler(log, nil))))
	child := workflow.Define("kid", func(_ workflow.Ctx, i int) (int, error) { return i, nil })
	do := last(sync.OnceFunc(func() { close(slow) }))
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
	h, err := parent.Start(ctx, eng, n)
	if err != nil {
		t.Fatal(err)
	}
	return ctx, eng, h, log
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
// the log says why and what to do: with the children cancelled first, in pieces,
// it ends with its own result.
func TestAParentThatCannotEndSaysWhatToDo(t *testing.T) {
	t.Parallel()
	ctx, eng, h, log := leftMany(t, "children_started=2500", func(ready func()) func(context.Context) (int, error) {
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
	if n, err := eng.CancelMatching(ctx, backend.RunQuery{Flow: "kid"}); err != nil || n != 2500 {
		t.Errorf("cancelled %d children, %v", n, err)
	}
	if got, err := h.Result(ctx); err != nil || got != 7 {
		t.Fatalf("the parent answered %d, %v; log:\n%s", got, err, log)
	}
}
