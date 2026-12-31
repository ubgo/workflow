package engine_test

import (
	"strings"
	"testing"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/engine"
	"github.com/ubgo/workflow/journal"
)

// says is a flow that says how far it is before and after it waits for its signal.
func says(goOn workflow.Signal[string]) workflow.Flow[in, out] {
	return workflow.Define("says", func(ctx workflow.Ctx, _ in) (out, error) {
		if err := workflow.Progress(ctx, "half"); err != nil {
			return out{}, err
		}
		if _, err := workflow.Wait(ctx, "go", goOn); err != nil {
			return out{}, err
		}
		return out{N: 1}, workflow.Progress(ctx, map[string]int{"percent": 100})
	}, workflow.Accepts(goOn))
}

// Info shows what a run said, whatever codec wrote it: also after the app began to
// encrypt, and to an engine that is no worker. The store has it sealed.
func TestInfoOpensTheProgress(t *testing.T) {
	r := newRig(t)
	sealed := engine.Codec(sealingCodec(t))
	goOn := workflow.NewSignal[string]("go")
	fl := says(goOn)
	shows := func(when string, eng *engine.Engine, ref workflow.RunRef, want string) {
		t.Helper()
		if i, err := eng.Info(r.ctx, ref); err != nil || string(i.Progress) != want {
			t.Errorf("%s people see %q, want %q (%v)", when, i.Progress, want, err)
		}
	}
	old := r.eng.Worker()
	if err := old.Register(fl); err != nil {
		t.Fatal(err)
	}
	stop := r.stoppable(old)
	h, err := fl.Start(r.ctx, r.eng, in{})
	if err != nil {
		t.Fatal(err)
	}
	r.eventually("the run to wait", func() bool { return r.status(h.Ref()) == journal.RunWaiting })
	stop()
	web := r.engine(sealed, engine.StartOnly())
	shows("before the app encrypted", web, h.Ref(), `"half"`)

	r.worker(r.engine(sealed), defs(fl))
	if err := workflow.Send(r.ctx, web, h.Ref(), goOn, "now"); err != nil {
		t.Fatal(err)
	}
	r.eventually("the run to end", func() bool { return r.status(h.Ref()) == journal.RunDone })
	shows("since then", web, h.Ref(), `{"percent":100}`)
	if row, err := r.eng.Get(r.ctx, h.Ref()); err != nil || strings.Contains(string(row.Progress), "percent") || row.ProgressCodec == journal.JSONCodec {
		t.Errorf("the store has %q of codec %q (%v), want it sealed", row.Progress, row.ProgressCodec, err)
	}
}

// A program without the key sees the rest of a run, no sealed bytes, and a line in its log.
func TestInfoWithoutTheKeyShowsNoProgress(t *testing.T) {
	r := newRig(t)
	goOn := workflow.NewSignal[string]("go")
	fl := says(goOn)
	eng := r.engine(engine.Codec(sealingCodec(t)))
	r.worker(eng, defs(fl))
	h, err := fl.Start(r.ctx, eng, in{})
	if err != nil {
		t.Fatal(err)
	}
	r.eventually("the run to wait", func() bool { return r.status(h.Ref()) == journal.RunWaiting })
	i, err := r.eng.Info(r.ctx, h.Ref())
	if err != nil || i.Progress != nil || i.Status != journal.RunWaiting || i.WaitingFor != "signal go" {
		t.Errorf("without the key: %+v, %v; want the run without its progress", i, err)
	}
	if s := r.log.String(); !strings.Contains(s, "the progress of a run does not open") || !strings.Contains(s, string(h.Ref().ID)) {
		t.Errorf("the log says nothing of it:\n%s", s)
	}
}
