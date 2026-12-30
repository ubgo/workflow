package engine_test

import (
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/engine"
	"github.com/ubgo/workflow/engine/backend"
	"github.com/ubgo/workflow/memory"
)

var (
	csPaid = workflow.NewSignal[string]("paid")
	csStop = workflow.NewSignal[string]("stop")
)

// csFlow is a body of flow cs that accepts the signals.
func csFlow(version int, signals ...workflow.Named) workflow.Definition {
	return workflow.Define("cs", func(workflow.Ctx, in) (out, error) { return out{}, nil }, workflow.Version(version), workflow.Accepts(signals...))
}

// A program that only has a Ref learns at its start that no live worker takes a
// signal it sends. What nobody can know is a line in the log, and no refusal.
func TestCheckSends(t *testing.T) {
	ref := workflow.Ref[in, out]("cs", workflow.Accepts(csPaid, csStop))
	old := func(v int) backend.ServedVersion { return backend.ServedVersion{Version: v} } // a release that did not say
	says := func(v int, signals ...string) backend.ServedVersion {
		return backend.ServedVersion{Version: v, Accepts: append([]string{}, signals...)}
	}
	for name, c := range map[string]struct {
		nodes [][]backend.ServedVersion
		ref   workflow.Definition
		no    []string // the error says each; none: no error
		log   string
	}{
		"the workers take both":           {[][]backend.ServedVersion{{says(1, "paid", "stop")}}, ref, nil, ""},
		"no worker takes one":             {[][]backend.ServedVersion{{says(1)}, {says(1), says(3, "paid")}}, ref, []string{"flow cs, signal stop", "[1 3]"}, `"signal":"paid","versions":[1]`},
		"no worker takes any":             {[][]backend.ServedVersion{{says(2)}}, ref, []string{"signal paid", "signal stop", "[2]"}, ""},
		"one version beside another does": {[][]backend.ServedVersion{{says(1, "paid")}, {says(2, "paid", "stop")}}, ref, nil, `"signal":"stop","versions":[1]`},
		"the version that takes over does": {[][]backend.ServedVersion{{{Version: 2, UpgradeFrom: 1, Accepts: []string{"paid", "stop"}}}},
			workflow.Ref[in, out]("cs", workflow.Version(1), workflow.Accepts(csStop)), nil, ""},
		"a worker does not say":      {[][]backend.ServedVersion{{says(2, "paid")}, {old(1)}}, ref, nil, "does not say what it accepts"},
		"no live worker":             {nil, ref, nil, "no live worker serves the flow"},
		"the Ref lists no signal":    {[][]backend.ServedVersion{{says(1)}}, workflow.Ref[in, out]("cs"), nil, ""},
		"another flow's worker does": {[][]backend.ServedVersion{{says(1, "paid", "stop")}}, workflow.Ref[in, out]("cs-other", workflow.Accepts(csPaid)), nil, "no live worker serves the flow"},
	} {
		t.Run(name, func(t *testing.T) {
			r := newFakeRig(t, engine.StartOnly())
			for i, vs := range c.nodes {
				req := backend.ClaimRequest{Node: string(rune('a' + i)), Lease: time.Minute, LiveWithin: time.Minute, Flows: map[string]backend.ServedFlow{"cs": {Versions: vs}}}
				if _, _, err := r.be.Claim(r.ctx, req); err != nil {
					t.Fatal(err)
				}
			}
			err := r.eng.CheckSends(r.ctx, c.ref)
			if errors.Is(err, workflow.ErrUnknownSignal) != (c.no != nil) || c.no == nil && err != nil {
				t.Fatalf("%v, refused must be %v", err, c.no != nil)
			}
			for _, want := range c.no {
				if !strings.Contains(err.Error(), want) {
					t.Errorf("%q does not say %q", err, want)
				}
			}
			if got := r.log.String(); c.log == "" && got != "" || !strings.Contains(got, c.log) {
				t.Errorf("the log is %q, want %q", got, c.log)
			}
			r.fk.Advance(2 * time.Minute) // the workers are gone: what they accepted refuses nobody
			if err := r.eng.CheckSends(r.ctx, c.ref); err != nil {
				t.Errorf("with no live worker: %v", err)
			}
		})
	}
}

// A real worker says what its bodies accept, a body registered with the asking
// engine counts, and what cannot be asked is an error.
func TestCheckSendsOfARealWorker(t *testing.T) {
	r := newFakeRig(t)
	web := r.engine(engine.StartOnly())
	ref := workflow.Ref[in, out]("cs", workflow.Accepts(csStop))
	r.worker(r.eng, []workflow.Definition{csFlow(1, csPaid)})
	r.idle(r.eng)
	if err := web.CheckSends(r.ctx, workflow.Ref[in, out]("cs", workflow.Accepts(csPaid)), ref); !errors.Is(err, workflow.ErrUnknownSignal) || strings.Contains(err.Error(), "paid") {
		t.Errorf("a signal version 1 does not accept: %v", err)
	}
	own := r.engine()
	if err := own.Worker().Register(csFlow(2, csPaid, csStop)); err != nil {
		t.Fatal(err)
	}
	if err := own.CheckSends(r.ctx, ref); err != nil {
		t.Errorf("a body of the engine's own accepts it: %v", err)
	}
	next := r.engine()
	r.worker(next, []workflow.Definition{csFlow(2, csPaid, csStop)})
	r.idle(next)
	if err := web.CheckSends(r.ctx, ref); err != nil {
		t.Errorf("a worker with the new body runs: %v", err)
	}
	if err := web.CheckSends(r.ctx, workflow.Ref[in, out]("bad name", workflow.Accepts(csStop))); !errors.Is(err, workflow.ErrMisuse) {
		t.Errorf("a Ref with a mistake: %v, want ErrMisuse", err)
	}
	bare := engine.New(struct{ backend.Backend }{memory.New()}, engine.Log(nil))
	if err := bare.CheckSends(r.ctx, ref); !errors.Is(err, workflow.ErrUnsupported) {
		t.Errorf("a backend without versions: %v, want ErrUnsupported", err)
	}
}
