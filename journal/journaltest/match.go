package journaltest

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"strings"
	"time"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/journal"
)

var approve = workflow.NewSignal[string]("approve")
var reject = workflow.NewSignal[string]("reject")

type chargeInput struct {
	Order string
	Cents int64
}

type charger struct{ p *provider }

func (charger) Name() string { return "charge" }
func (c charger) Run(ctx context.Context, in chargeInput) (string, error) {
	return c.p.call(ctx, "charge", fmt.Sprint(in.Order, " ", in.Cents), true)
}

// matchCases are deploys that change a flow while its run waits.
var matchCases = slices.Concat(
	deployCases(),
	[]suiteCase{
		{"a call removed before the wait stops a run that would only park again", removedCallStopsAParkedRun},
		{"a flag that flips while the run waits stops it", flippedFlagStopsTheRun},
		{"a changed run keeps signals and resumes after the fix", changedRunKeepsItsSignals},
		{"a layout, a key order and an omitted zero do not change an input", layoutDoesNotChangeAnInput},
		{"a new call waits for branches, and stops when none can reach the rest", newCallWaitsForBranches},
		{"versions: a run stays on its body, and moves only by opt-in", runStaysOnItsVersion},
		{"equal requests under one id both run, each once", equalRequestsBothRun},
	},
)

func removedCallStopsAParkedRun(s *suite) {
	mk := func(both bool) workflow.Flow[string, string] {
		return workflow.Define("f", func(ctx workflow.Ctx, in string) (string, error) {
			if both {
				if _, err := do(ctx, "a", s.plain("a"), in); err != nil {
					return "", err
				}
			}
			return workflow.Wait(ctx, "ok", approve)
		}, workflow.Accepts(approve))
	}
	stops(s, mk(true), "r", "x", workflow.StatusWaiting)
	stops(s, mk(false), "r", "x", workflow.StatusChanged)
	stops(s, mk(true), "r", "x", workflow.StatusWaiting)
}

func flippedFlagStopsTheRun(s *suite) {
	flag := false
	fl := workflow.Define("flag", func(ctx workflow.Ctx, in string) (string, error) {
		id := "old-path"
		if flag { // the mistake: a decision made outside a call
			id = "new-path"
		}
		if _, err := do(ctx, id, s.plain(id), in); err != nil {
			return "", err
		}
		return workflow.Wait(ctx, "ok", approve)
	}, workflow.Accepts(approve))
	stops(s, fl, "r", "x", workflow.StatusWaiting)
	flag = true
	s.mustSend("r", "approve", `"yes"`)
	stops(s, fl, "r", "x", workflow.StatusChanged)
	s.equal("the other path never ran", s.world.asked("new-path x"), 0)
}

func changedRunKeepsItsSignals(s *suite) {
	a := workflow.Define("f", func(ctx workflow.Ctx, _ string) (string, error) {
		if _, err := do(ctx, "a", s.plain("a"), "x"); err != nil {
			return "", err
		}
		return workflow.Wait(ctx, "ok", approve)
	}, workflow.Accepts(approve))
	b := workflow.Define("f", func(ctx workflow.Ctx, _ string) (string, error) { return do(ctx, "b", s.plain("b"), "x") }, workflow.Accepts(approve))
	stops(s, a, "r", "", workflow.StatusWaiting)
	stops(s, b, "r", "", workflow.StatusChanged)
	s.mustSend("r", "approve", `"yes"`)
	s.equal("status", s.view("r").Status, journal.RunChanged)
	s.equal("output", done(s, a, "r", ""), "yes")
}

func layoutDoesNotChangeAnInput(s *suite) {
	type v1 struct {
		B int
		A map[string]int
	}
	type v2 struct {
		A map[string]int
		B int
		C *int      `json:",omitempty"`
		D time.Time `json:",omitzero"`
	}
	in := map[string]int{"y": 2, "x": 1}
	one := workflow.Define("f", jsonFlow(func() any { return v1{B: 1 << 60, A: in} }), workflow.Accepts(approve))
	two := workflow.Define("f", jsonFlow(func() any { return v2{B: 1 << 60, A: in} }), workflow.Accepts(approve))
	three := workflow.Define("f", jsonFlow(func() any { return v2{B: 1<<60 + 1, A: in} }), workflow.Accepts(approve))
	stops(s, one, "r", "", workflow.StatusWaiting)
	s.mustSend("r", "approve", `"yes"`)
	stops(s, three, "r", "", workflow.StatusChanged) // one digit of a 64-bit id
	done(s, two, "r", "")
}

func newCallWaitsForBranches(s *suite) {
	first := workflow.Define("f", func(ctx workflow.Ctx, _ string) (string, error) {
		b := workflow.Go(ctx, func(ctx workflow.Ctx) (string, error) { return do(ctx, "side", s.plain("side"), "x") })
		if _, err := b.Get(ctx); err != nil {
			return "", err
		}
		return workflow.Wait(ctx, "ok", approve)
	}, workflow.Accepts(approve))
	stops(s, first, "r", "", workflow.StatusWaiting)
	s.mustSend("r", "approve", `"yes"`)
	lost := workflow.Define("f", func(ctx workflow.Ctx, _ string) (string, error) {
		asked := make(chan struct{})
		b := workflow.Go(ctx, func(workflow.Ctx) (string, error) { <-asked; return "", nil })
		if _, err := workflow.Do(ctx, "new", takesTold{s.plain("new")}, told{"x", asked}); err != nil {
			return "", err
		}
		return b.Get(ctx)
	}, workflow.Accepts(approve))
	stops(s, lost, "r", "", workflow.StatusChanged)
	s.equal("the new call", s.world.asked("new x"), 0)
	late := workflow.Define("f", func(ctx workflow.Ctx, _ string) (string, error) {
		asked := make(chan struct{})
		b := workflow.Go(ctx, func(ctx workflow.Ctx) (string, error) {
			<-asked
			return do(ctx, "side", s.plain("side"), "x")
		})
		w, err := workflow.Wait(ctx, "ok", approve)
		if err != nil {
			return "", err
		}
		if _, err := workflow.Do(ctx, "after", takesTold{s.plain("after")}, told{"x", asked}); err != nil { // new: waits for the branch's saved call
			return "", err
		}
		_, err = b.Get(ctx)
		return w, err
	}, workflow.Accepts(approve))
	s.equal("output", done(s, late, "r", ""), "yes")
	s.equal("the side call", s.world.asked("side x"), 1)
}

func runStaysOnItsVersion(s *suite) {
	mk := func(name string, opts ...workflow.DefineOption) workflow.Flow[string, string] {
		return workflow.Define("order", func(ctx workflow.Ctx, _ string) (string, error) {
			if _, err := do(ctx, "a", s.plain("a"), "x"); err != nil {
				return "", err
			}
			w, err := workflow.Wait(ctx, "ok", approve)
			if err != nil {
				return "", err
			}
			if workflow.Info(ctx).Version >= 2 {
				if _, err := do(ctx, "sms", s.plain("sms"), "x"); err != nil {
					return "", err
				}
			}
			return name + " " + w, nil
		}, append(opts, workflow.Accepts(approve))...)
	}
	v1, v2, up := mk("v1"), mk("v2", workflow.Version(2)), mk("up", workflow.Version(2), workflow.UpgradeFrom(1))
	stops(s, v1, "r", "", workflow.StatusWaiting)
	if _, err := inline(s, v2, "r", ""); !errors.Is(err, journal.ErrPinned) {
		s.Fatalf("version 2 took a version 1 run: %v", err)
	}
	stops(s, up, "r", "", workflow.StatusWaiting)
	s.equal("the pin after an upgrade", s.view("r").Pin, 1)
	s.mustSend("r", "approve", `"yes"`)
	s.equal("a rollback still serves it", done(s, v1, "r", ""), "v1 yes")
	s.equal("sms to a version 1 run", s.world.asked("sms x"), 0)
}

func equalRequestsBothRun(s *suite) {
	fl := workflow.Define("twice", func(ctx workflow.Ctx, _ string) (string, error) {
		for range 2 {
			if _, err := workflow.Do(ctx, "charge", charger{s.world}, chargeInput{"42", 500}); err != nil {
				return "", err
			}
		}
		return workflow.Wait(ctx, "ok", approve)
	}, workflow.Accepts(approve))
	stops(s, fl, "r", "", workflow.StatusWaiting)
	s.mustSend("r", "approve", `"yes"`)
	done(s, fl, "r", "")
	s.equal("effects", s.world.count("charge 42 500"), 2)
	s.equal("requests", s.world.asked("charge 42 500"), 2)
	k := s.world.keysOf("charge 42 500")
	s.equal("keys", strings.HasSuffix(k[0], "#0") && strings.HasSuffix(k[1], "#1"), true)
}

// jsonFlow makes one saved call with an input of any type, then waits.
func jsonFlow(in func() any) func(workflow.Ctx, string) (string, error) {
	return func(ctx workflow.Ctx, _ string) (string, error) {
		if _, err := workflow.Do(ctx, "send", anyAction{}, in()); err != nil {
			return "", err
		}
		return workflow.Wait(ctx, "ok", approve)
	}
}

type anyAction struct{}

func (anyAction) Name() string                          { return "send" }
func (anyAction) Run(context.Context, any) (int, error) { return 0, nil }

// told is an input that closes asked when a call with it is made: it is read
// just before the call looks for its place in the history, and nothing outside
// the library is nearer to a new call that waits there.
type told struct {
	In    string
	asked chan struct{}
}

func (v told) MarshalJSON() ([]byte, error) {
	select {
	case <-v.asked:
	default:
		close(v.asked)
	}
	return json.Marshal(v.In)
}

func (v *told) UnmarshalJSON(b []byte) error { return json.Unmarshal(b, &v.In) }

// takesTold is an action that takes a told.
type takesTold struct{ action }

func (a takesTold) Run(ctx context.Context, in told) (string, error) { return a.action.Run(ctx, in.In) }

// body is the function of a flow.
type body = func(workflow.Ctx, string) (string, error)

// releasedBody charges and reserves, waits, and ships.
func releasedBody(s *suite) body {
	return func(ctx workflow.Ctx, in string) (string, error) {
		if _, err := do(ctx, "charge", s.keyed("charge"), in); err != nil {
			return "", err
		}
		if _, err := do(ctx, "reserve", s.keyed("reserve"), in); err != nil {
			return "", err
		}
		if _, err := workflow.Wait(ctx, "ok", approve); err != nil {
			return "", err
		}
		return do(ctx, "ship", s.keyed("ship"), in)
	}
}

// deploys are the changes to releasedBody, and why each stops a run that waits.
var deploys = []struct {
	name string
	edit func(s *suite) body
	why  string // "" when the run finishes on the new code
}{
	{"same code", releasedBody, ""},
	{"a call added after the wait", func(s *suite) body {
		return func(ctx workflow.Ctx, in string) (string, error) {
			out, err := releasedBody(s)(ctx, in)
			if err != nil {
				return "", err
			}
			return do(ctx, "audit", s.keyed("audit"), out)
		}
	}, ""},
	{"a finished call renamed", func(s *suite) body {
		return func(ctx workflow.Ctx, in string) (string, error) {
			if _, err := do(ctx, "charge-card", s.keyed("charge"), in); err != nil {
				return "", err
			}
			return releasedBody(s)(ctx, in)
		}
	}, "saved call charge#0 was not reached"},
	{"a finished call removed", func(s *suite) body {
		return func(ctx workflow.Ctx, in string) (string, error) {
			if _, err := do(ctx, "charge", s.keyed("charge"), in); err != nil {
				return "", err
			}
			return workflow.Wait(ctx, "ok", approve)
		}
	}, "saved call reserve#0 was not reached"},
	{"another action under the same id", func(s *suite) body {
		return func(ctx workflow.Ctx, in string) (string, error) { return do(ctx, "charge", s.keyed("refund"), in) }
	}, `charge#0 was saved as "charge", the code now calls "refund"`},
	{"another kind", func(s *suite) body {
		return func(ctx workflow.Ctx, in string) (string, error) {
			return workflow.Run(ctx, "charge", func(context.Context) (string, error) { return "", nil })
		}
	}, "saved as a do, the code now makes a run"},
	{"another input", func(s *suite) body {
		return func(ctx workflow.Ctx, in string) (string, error) { return releasedBody(s)(ctx, in+"!") }
	}, "charge#0 was saved with another input"},
	{"the wait renamed", func(s *suite) body {
		return func(ctx workflow.Ctx, in string) (string, error) {
			if _, err := do(ctx, "charge", s.keyed("charge"), in); err != nil {
				return "", err
			}
			if _, err := do(ctx, "reserve", s.keyed("reserve"), in); err != nil {
				return "", err
			}
			return workflow.Wait(ctx, "okay", approve)
		}
	}, "saved call ok#0 was not reached"},
	{"the wait on another signal", func(s *suite) body {
		return func(ctx workflow.Ctx, in string) (string, error) {
			if _, err := do(ctx, "charge", s.keyed("charge"), in); err != nil {
				return "", err
			}
			if _, err := do(ctx, "reserve", s.keyed("reserve"), in); err != nil {
				return "", err
			}
			return workflow.Wait(ctx, "ok", reject)
		}
	}, `ok#0 was saved as "approve", the code now calls "reject"`},
	{"the wait edited into a Select", func(s *suite) body {
		return func(ctx workflow.Ctx, in string) (string, error) {
			if _, err := do(ctx, "charge", s.keyed("charge"), in); err != nil {
				return "", err
			}
			if _, err := do(ctx, "reserve", s.keyed("reserve"), in); err != nil {
				return "", err
			}
			return workflow.Select(ctx, "ok", workflow.On(approve, func(_ workflow.Ctx, v string) (string, error) { return v, nil }))
		}
	}, "saved as a wait, the code now makes a select"},
	{"finished calls moved into branches", func(s *suite) body {
		return func(ctx workflow.Ctx, in string) (string, error) {
			a := workflow.Go(ctx, func(ctx workflow.Ctx) (string, error) { return do(ctx, "charge", s.keyed("charge"), in) })
			b := workflow.Go(ctx, func(ctx workflow.Ctx) (string, error) { return do(ctx, "reserve", s.keyed("reserve"), in) })
			if _, err := a.Get(ctx); err != nil {
				return "", err
			}
			if _, err := b.Get(ctx); err != nil {
				return "", err
			}
			if _, err := workflow.Wait(ctx, "ok", approve); err != nil {
				return "", err
			}
			return do(ctx, "ship", s.keyed("ship"), in)
		}
	}, ""},
}

// deployCases change the code while a run waits.
func deployCases() (cases []suiteCase) {
	for _, d := range deploys {
		cases = append(cases, suiteCase{"deploy: " + d.name, func(s *suite) { deployDuringWait(s, d.edit, d.why) }})
	}
	return cases
}

func deployDuringWait(s *suite, edit func(s *suite) body, why string) {
	accepts := workflow.Accepts(approve, reject)
	v1 := workflow.Define("order", releasedBody(s), accepts)
	stops(s, v1, "o", "42", workflow.StatusWaiting, workflow.ErrWaiting)
	s.reopen()
	s.mustSend("o", "approve", `"yes"`)
	v2 := workflow.Define("order", edit(s), accepts)
	if why == "" {
		done(s, v2, "o", "42")
	} else {
		err := stops(s, v2, "o", "42", workflow.StatusChanged, workflow.ErrChanged)
		if !strings.Contains(err.Error(), why) {
			s.Fatalf("error %q does not say %q", err, why)
		}
		s.equal("nothing ran on the new code", s.world.asked("ship 42")+s.world.asked("refund 42"), 0)
		done(s, v1, "o", "42") // the old body back, and the run finishes
	}
	s.equal("charges", s.world.count("charge 42"), 1)
	s.equal("requests to charge", s.world.asked("charge 42"), 1)
	s.equal("shipments", s.world.count("ship 42"), 1)
}
