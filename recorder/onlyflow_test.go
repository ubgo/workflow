package recorder_test

import (
	"testing"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/recorder"
)

// A reconciler with WithOnlyFlow leaves the runs of other flows alone.
func TestReconcileOnlyFlow(t *testing.T) {
	other := workflow.Define("other", func(workflow.Ctx, order) (receipt, error) { return receipt{}, nil })
	r := newRig(t, rigOpts{noWorker: true}, greet, other)
	for _, fl := range []workflow.Flow[order, receipt]{greet, other, other} {
		if _, err := fl.Start(r.ctx, r.eng, order{ID: "o"}); err != nil {
			t.Fatal(err)
		}
	}
	if rep := r.once(r.reconciler(recorder.WithOnlyFlow("greet"))); rep.Runs != 1 || rep.Updated != 1 {
		t.Fatalf("read %d runs and copied %d, want the one run of greet", rep.Runs, rep.Updated)
	}
	p, err := r.rec.Store().Runs(r.ctx, recorder.Query{})
	if err != nil || len(p.Runs) != 1 || p.Runs[0].Flow != "greet" {
		t.Fatalf("the store has %+v, %v; want the run of greet alone", p.Runs, err)
	}
}
