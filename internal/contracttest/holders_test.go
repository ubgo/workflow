package contracttest

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/filestore"
	"github.com/ubgo/workflow/internal/seal"
	"github.com/ubgo/workflow/journal"
)

// A person deletes a run's folder to start over, while another process keeps
// the old records in memory.
func TestADeletedRunIsNotServedFromMemory(t *testing.T) {
	dir := t.TempDir()
	sig := workflow.NewSignal[string]("go")
	price := "old price"
	fl := workflow.Define("f", func(ctx workflow.Ctx, _ string) (string, error) {
		p, err := workflow.Do(ctx, "price", keyedAct("price", func(context.Context, string) (string, error) { return price, nil }), "x")
		if err != nil {
			return "", err
		}
		_, err = workflow.Wait(ctx, "ok", sig)
		return p, err
	}, workflow.Accepts(sig))
	server := filestore.Dir(dir)
	_, _ = workflow.RunInline(bg, fl, "x", workflow.Store(server), workflow.RunIDOf("r"))
	if err := os.RemoveAll(dir + "/r"); err != nil {
		t.Fatal(err)
	}
	price = "new price"
	_, _ = workflow.RunInline(bg, fl, "x", workflow.Store(filestore.Dir(dir)), workflow.RunIDOf("r")) // another process
	out, err := workflow.RunInline(bg, fl, "x", workflow.Store(server), workflow.RunIDOf("r"), answerYes)
	if err != nil || out != "new price" {
		t.Fatalf("the run ends with a result of the deleted run: %q %v", out, err)
	}
}

// Two processes never hold one run of the file store at the same time.
func TestTwoProcessesNeverHoldOneRun(t *testing.T) {
	dir := t.TempDir()
	a, b := filestore.Dir(dir), filestore.Dir(dir)
	fp := journal.BeginRequest{Run: "r", Flow: "f", Version: 1, Input: []byte("1"), InputFP: "x", KeyHash: "sha256"}
	for i := range 3000 {
		req := fp
		req.Run = journal.RunID(fmt.Sprintf("r%d", i%50))
		b1, err := a.Begin(bg, req)
		if err != nil {
			t.Fatal(err)
		}
		done := make(chan journal.Begun)
		go func() { x, _ := a.Begin(bg, req); done <- x }()
		_, _ = a.Settle(bg, b1.Lease, journal.Settlement{Run: req.Run, Status: journal.RunWaiting})
		b2 := <-done
		if b2.Lease != (journal.Lease{}) {
			if x, err := b.Begin(bg, req); err == nil {
				t.Fatalf("round %d: two processes hold run %s: leases %v and %v", i, req.Run, b2.Lease, x.Lease)
			}
			_, _ = a.Settle(bg, b2.Lease, journal.Settlement{Run: req.Run, Status: journal.RunWaiting})
		}
	}
}

// A Settle that failed gives the run back: another process can take it at once.
func TestAFailedSettleGivesTheRunBack(t *testing.T) {
	dir := t.TempDir()
	st := filestore.Dir(dir)
	fl := workflow.Define("p", func(ctx workflow.Ctx, _ int) (int, error) { return workflow.Run(ctx, "a", one) })
	_, err := workflow.RunInline(bg, fl, 1, workflow.Store(st), workflow.RunIDOf("r"), workflow.Observe(func(o workflow.Observed) {
		if o.Record.Status == journal.StatusDone {
			_ = os.Chmod(filepath.Join(dir, "r"), 0o555)
		}
	}))
	_ = os.Chmod(filepath.Join(dir, "r"), 0o755)
	if err == nil {
		t.Fatal("setting: the settle did not fail (root may write in every folder)")
	}
	if _, err = workflow.RunInline(bg, fl, 1, workflow.Store(filestore.Dir(dir)), workflow.RunIDOf("r")); err != nil {
		t.Fatal("another process, the disk fine again:", err)
	}
}

// A Begin that is refused leaves the run with the pass that holds it.
func TestARefusedBeginKeepsTheHold(t *testing.T) {
	dir := t.TempDir()
	a, b := filestore.Dir(dir), filestore.Dir(dir)
	req := journal.BeginRequest{Run: "r", Flow: "f", Version: 1, Input: []byte("1"), InputFP: "x", KeyHash: "sha256"}
	if _, err := a.Begin(bg, req); err != nil {
		t.Fatal(err)
	}
	other := req
	other.Input, other.InputFP = []byte("2"), "y"
	if _, err := a.Begin(bg, other); !errors.Is(err, workflow.ErrKeyConflict) {
		t.Fatal(err)
	}
	if _, err := b.Begin(bg, req); !errors.Is(err, journal.ErrLeaseLost) {
		t.Fatalf("a second process took a run that is held: %v", err)
	}
}

// A child failed, and its end waits for the parent. Another process resets the child just
// as the parent takes that end: the parent does not end by it.
func TestAParentDoesNotTakeAnEndThatAResetWithdrew(t *testing.T) {
	ctx, dir := context.Background(), t.TempDir()
	mine, other := filestore.Dir(dir), filestore.Dir(dir) // two processes on one folder
	ok, fail := workflow.NewSignal[int]("ok"), true
	child := workflow.Define("child", func(ctx workflow.Ctx, _ int) (int, error) {
		if _, err := workflow.Wait(ctx, "w", ok); err != nil {
			return 0, err
		}
		return workflow.Run(ctx, "a", func(context.Context) (int, error) {
			if fail {
				return 0, errors.New("boom")
			}
			return 7, nil
		})
	}, workflow.Accepts(ok))
	parent := workflow.Define("parent", func(ctx workflow.Ctx, _ int) (int, error) { return workflow.Call(ctx, "c", child, 1) })
	_, _ = workflow.RunInline(ctx, parent, 1, workflow.Store(mine), workflow.RunIDOf("p"))
	v, _ := mine.View(ctx, "p")
	kid := v.Children[0].Run
	if _, err := mine.Deliver(ctx, kid, journal.Record{ID: "ok", Output: []byte("1")}); err != nil {
		t.Fatal(err)
	}
	_, err := workflow.RunInline(ctx, child, 1, workflow.Store(mine), workflow.RunIDOf(kid)) // fails: its end is kept for the parent
	t.Log("child:", err)
	reset := errors.New("not reached")
	_, err = workflow.RunInline(ctx, parent, 1, workflow.RunIDOf("p"), workflow.Store(&takes{mine, func() {
		b, err := other.Begin(ctx, journal.BeginRequest{Run: kid, Operator: true, Now: time.Now()})
		if err == nil {
			_, err = other.Reset(ctx, kid, b.Lease, journal.ResetRequest{From: "a#0"})
		}
		reset = err
	}}))
	k, _ := mine.View(ctx, kid)
	p, _ := mine.View(ctx, "p")
	if reset != nil {
		t.Fatal("setting: the reset by the other process: ", reset)
	}
	if p.Status == journal.RunFailed {
		t.Fatalf("the reset withdrew the end, and the parent took it all the same: parent %s (%v), child %s on attempt %d", p.Status, err, k.Status, k.Attempt)
	}
}

// keyHost holds two runs that used the key "deploy:api" one after the other,
// started without KeepKey. It refuses a cancel by that key, as 4.5 asks.
type keyHost struct {
	workflow.Host
	holder    workflow.RunID
	cancelled []workflow.RunID
}

func (*keyHost) Sealed(seal.Token) {}
func (h *keyHost) Info(_ context.Context, ref workflow.RunRef) (workflow.RunInfo, error) {
	if ref.ID == "" {
		ref.ID = h.holder
	}
	return workflow.RunInfo{Ref: ref}, nil
}
func (h *keyHost) Cancel(_ context.Context, ref workflow.RunRef) error {
	if ref.ID == "" {
		return workflow.ErrMisuse // a live-only key: it may name a later run
	}
	h.cancelled = append(h.cancelled, ref.ID)
	return nil
}

func TestCancelByAKeyAnotherRunTook(t *testing.T) {
	deploy := workflow.Define("deploy", func(workflow.Ctx, int) (int, error) { return 0, nil })
	h := &keyHost{holder: "build-1"}
	stale := deploy.Attach(h, deploy.Key("deploy:api")) // an operator's page about build 1
	h.holder = "build-2"                                // build 1 ended, and build 2 took the key
	if err := stale.Cancel(context.Background()); !errors.Is(err, workflow.ErrMisuse) || len(h.cancelled) > 0 {
		t.Fatalf("cancel by a live-only key: %v, and it cancelled %v", err, h.cancelled)
	}
	if _, err := stale.Info(bg); err != nil { // from here on it names build 2
		t.Fatal(err)
	}
	h.holder = "build-3"
	if err := stale.Cancel(bg); err != nil || len(h.cancelled) != 1 || h.cancelled[0] != "build-2" {
		t.Fatalf("%v, and it cancelled %v", err, h.cancelled)
	}
}
