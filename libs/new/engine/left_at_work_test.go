package engine_test

import (
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/engine"
)

// A job that ignores its ctx is left at work after the grace, and the log says so, with the
// run, the flow and the grace. A job that obeys its ctx leaves nothing to say.
func TestAJobLeftAtWorkIsLogged(t *testing.T) {
	const line = "still at work after the grace"
	for name, obeys := range map[string]bool{"it ignores its ctx": false, "it obeys its ctx": true} {
		t.Run(name, func(t *testing.T) {
			r := newRig(t, engine.Grace(20*time.Millisecond), engine.Lease(600*time.Millisecond))
			began, free := make(chan struct{}), make(chan struct{})
			defer close(free)
			job := workflow.Define("report", func(ctx workflow.Ctx, _ in) (out, error) {
				close(began)
				if obeys {
					<-ctx.Done()
					return out{}, ctx.Err()
				}
				<-free
				return out{}, nil
			})
			r.worker(r.eng, defs(job))
			h, err := job.Start(r.ctx, r.eng, in{})
			if err != nil {
				t.Fatal(err)
			}
			recv(t, began, "the job")
			if err := r.eng.Cancel(r.ctx, h.Ref()); err != nil {
				t.Fatal(err)
			}
			r.eventually("the run to be cancelled", func() bool { return r.status(h.Ref()) == workflow.StatusCancelled })
			r.idle(r.eng)
			said := ""
			for l := range strings.Lines(r.log.String()) {
				if strings.Contains(l, line) {
					said += l
				}
			}
			if obeys {
				if said != "" {
					t.Errorf("the log says %s", said)
				}
				return
			}
			for _, want := range []string{`"level":"WARN"`, string(h.Ref().ID), `"flow":"report"`, `"grace":20000000`} {
				if strings.Count(said, line) != 1 || !strings.Contains(said, want) {
					t.Errorf("the log says %q, want one line with %s", said, want)
				}
			}
		})
	}
}

// A body that failed is over, but its branch waits on a channel that nobody closes. Nothing ends
// the run, since the branch might compute, so the log says it, with the error that nobody saved
// yet, and says it again. A cancel frees the run. A branch that comes back lets it end as the
// body said.
func TestABranchThatStandsStillIsLogged(t *testing.T) {
	const line = "a Go branch of it stands still"
	for name, comesBack := range map[string]bool{"it is blocked": false, "it computes for long": true} {
		t.Run(name, func(t *testing.T) {
			// a worker hears of a cancel when it renews its lease, after a third of it
			r := newRig(t, engine.Grace(20*time.Millisecond), engine.Lease(3*time.Second))
			items := make(chan string)
			if !comesBack {
				defer close(items)
			}
			fl := workflow.Define("pack", func(ctx workflow.Ctx, _ in) (out, error) {
				workflow.Go(ctx, func(workflow.Ctx) (string, error) { return <-items, nil })
				return out{}, errors.New("no courier")
			})
			r.worker(r.eng, defs(fl))
			h, err := fl.Start(r.ctx, r.eng, in{})
			if err != nil {
				t.Fatal(err)
			}
			r.eventually("two warnings", func() bool { return strings.Count(r.log.String(), line) > 1 })
			if s := r.status(h.Ref()); s != workflow.StatusRunning {
				t.Fatalf("setting: the run is %s while its branch is at work", s)
			}
			for l := range strings.Lines(r.log.String()) {
				if !strings.Contains(l, line) {
					continue
				}
				for _, want := range []string{`"level":"WARN"`, string(h.Ref().ID), `"flow":"pack"`, "over_for", "no courier"} {
					if !strings.Contains(l, want) {
						t.Errorf("the log says %q, want %s in it", l, want)
					}
				}
			}
			want := workflow.StatusCancelled
			if comesBack {
				want = workflow.StatusFailed
				close(items)
			} else if err := r.eng.Cancel(r.ctx, h.Ref()); err != nil {
				t.Fatal(err)
			}
			r.eventually("the run to end", func() bool { return r.status(h.Ref()) == want })
		})
	}
}
