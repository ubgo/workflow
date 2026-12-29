package engine_test

import (
	"context"
	"errors"
	"testing"

	"github.com/ubgo/workflow"
)

// A plain job's body acts, and its worker is stopped: the run is given back,
// and nobody knows what the body did. A later no settles it only when the body
// read its key.
func TestJobStoppedAfterItActed(t *testing.T) {
	for _, keyed := range []bool{false, true} {
		r := newRig(t)
		entered, tries := make(chan struct{}), 0
		job := workflow.Define("job", func(ctx workflow.Ctx, v in) (out, error) {
			if keyed {
				workflow.CallKey(ctx)
			}
			if tries++; tries == 1 {
				close(entered)
				<-ctx.Done()
				return out{}, ctx.Err()
			}
			return out{}, workflow.Permanent(errors.New("no"))
		})
		w := r.eng.Worker()
		if err := w.Register(job); err != nil {
			t.Fatal(err)
		}
		ctx, cancel := context.WithCancel(r.ctx)
		done := make(chan error, 1)
		go func() { done <- w.Start(ctx) }()
		h, err := job.Start(r.ctx, r.eng, in{ID: "j"})
		if err != nil {
			t.Fatal(err)
		}
		recv(t, entered, "the body")
		cancel()
		_ = stopped(t, done)
		r.worker(r.eng, defs(job))
		if _, err := h.Result(r.ctx); err == nil || tries < 2 { // the worker that stops may take it up once more
			t.Fatalf("the job ended %v after %d passes", err, tries)
		}
		v, err := r.be.View(r.ctx, h.Ref().ID)
		if err != nil {
			t.Fatal(err)
		}
		if s := v.Stands(); (len(s) == 0) != keyed {
			t.Errorf("reads its key %v: %+v may stand", keyed, s)
		}
	}
}
