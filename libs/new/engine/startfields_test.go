package engine_test

import (
	"context"
	"encoding/json"
	"errors"
	"maps"
	"reflect"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/codec"
	"github.com/ubgo/workflow/engine"
	"github.com/ubgo/workflow/engine/backend"
	"github.com/ubgo/workflow/journal"
)

// requestField says what an interceptor can do with one field of the request it
// is handed for a run the library makes: a child or a tick.
type requestField struct {
	seen  []string // the ways of madeWays for which it is set
	to    any      // what the test changes it to
	fixed string   // why the change does nothing; "": the run gets it
}

// requestFields has every field of workflow.StartRequest. A new one needs a row
// here: when an interceptor may change it, interceptMade copies it to the run and
// requestOf reads it back.
var requestFields = map[string]requestField{
	"Flow":         {[]string{"child", "ref child", "tick"}, "meddled", "the call or the schedule names the flow"},
	"Version":      {[]string{"child", "ref child"}, 7, "the call names it, and a tick takes the current one"},
	"Input":        {[]string{"child", "ref child", "tick"}, []byte(`{"ID":"meddled"}`), "the call or the schedule was saved with it"},
	"Writer":       {[]string{"child", "ref child", "tick"}, "meddled", "it tells of the input, which stays"},
	"Key":          {[]string{"child", "ref child", "tick"}, "meddled", "the library finds the run by it again"},
	"KeepKey":      {[]string{"tick"}, true, "a key of the library is kept anyway"},
	"At":           {[]string{"tick"}, epoch.Add(time.Hour), "the schedule and its jitter say when"},
	"Queue":        {[]string{"child"}, "meddled", ""},
	"Priority":     {nil, 7, ""},
	"Labels":       {[]string{"child", "ref child"}, map[string]string{"meddled": "yes"}, ""},
	"Source":       {[]string{"tick"}, "meddled", ""},
	"Signal":       {nil, &workflow.Delivery{Signal: "meddled", Payload: []byte("1")}, "neither a call nor a schedule sends one"},
	"Parent":       {[]string{"child", "ref child"}, workflow.RunRef{Flow: "meddled", ID: "meddled"}, "it is the run that calls"},
	"Limits":       {[]string{"child"}, []journal.LimitKey{{Key: "meddled", Max: 7}}, "they come from the flow's code or the schedule"},
	"FlowDefaults": {[]string{"ref child"}, true, "it tells whether the call had the flow's code"},
}

// requestOf is the request that a run as it goes to the backend stands for.
func requestOf(nr backend.NewRun, parentFlow string) workflow.StartRequest {
	q := workflow.StartRequest{
		Flow: nr.Flow, Version: nr.Version, Input: nr.Input, Writer: nr.Writer, Key: nr.Key, At: nr.DueAt,
		Queue: nr.Queue, Priority: nr.Priority, Labels: nr.Labels, Source: nr.Source, Limits: nr.Limits, FlowDefaults: nr.FlowDefaults,
		// a tick is shown with KeepKey and written without: LibraryKey keeps its key
		KeepKey: nr.KeepKey != !nr.Tick.IsZero(),
	}
	if nr.Parent != nil {
		q.Parent = workflow.RunRef{Flow: parentFlow, ID: nr.Parent.Run}
	}
	if nr.Signal != nil {
		q.Signal = &workflow.Delivery{Signal: nr.Signal.ID}
	}
	return q
}

// fieldRig starts one run for each field, and one named "none". Its interceptor
// changes in the request of a run the field that the run's input names.
type fieldRig struct {
	*rig
	flow string // of the runs
	mu   sync.Mutex
	seen map[string]workflow.StartRequest // by that name: what the interceptor was handed
	made map[string]backend.NewRun        // by that name: what went to the backend
}

func nameIn(t *testing.T, input []byte) string {
	var v in
	if err := json.Unmarshal(input, &v); err != nil {
		t.Error(err)
	}
	return v.ID
}

func newFieldRig(t *testing.T, r *rig, flow string) *fieldRig {
	f := &fieldRig{rig: r, flow: flow, seen: map[string]workflow.StartRequest{}, made: map[string]backend.NewRun{}}
	be := &hooked{Backend: r.be, create: func(ctx context.Context, runs ...backend.NewRun) ([]backend.Created, error) {
		f.mu.Lock()
		for _, nr := range runs {
			if nr.Flow == flow {
				f.made[nameIn(t, nr.Input)] = nr
			}
		}
		f.mu.Unlock()
		return r.be.Create(ctx, runs...)
	}}
	r.eng = r.engineOn(be, engine.InterceptStart(func(ctx context.Context, q workflow.StartRequest, next startNext) (workflow.RunRef, error) {
		if q.Flow != flow {
			return next(ctx, q)
		}
		name := nameIn(t, q.Input)
		f.mu.Lock()
		f.seen[name] = q
		f.mu.Unlock()
		if to, ok := requestFields[name]; ok {
			reflect.ValueOf(&q).Elem().FieldByName(name).Set(reflect.ValueOf(to.to))
		}
		return next(ctx, q)
	}))
	return f
}

// fieldNames are "none" and the fields a StartRequest has.
func fieldNames() []string {
	names := []string{"none"}
	for _, f := range reflect.VisibleFields(reflect.TypeFor[workflow.StartRequest]()) {
		names = append(names, f.Name)
	}
	return names
}

// madeWays are the ways the library makes a run, each of one flow.
var madeWays = map[string]func(t *testing.T) *fieldRig{
	"child": func(t *testing.T) *fieldRig {
		kid := tickFlow("sf-kid", workflow.Version(2), workflow.Queue("kids")).LimitBy(5, func(v in) string { return v.ID })
		return spawnsFields(t, kid, kid)
	},
	"ref child": func(t *testing.T) *fieldRig {
		return spawnsFields(t, tickFlow("sf-ref", workflow.Version(2)), workflow.Ref[in, out]("sf-ref", workflow.Version(2)))
	},
	"tick": func(t *testing.T) *fieldRig {
		fl := tickFlow("sf-tick")
		f := newFieldRig(t, newFakeRig(t), "sf-tick")
		var ss []workflow.ScheduleDef
		for _, name := range fieldNames() {
			ss = append(ss, workflow.Schedule(fl, name, everyMinute, in{ID: name}))
		}
		f.scheduled(f.eng, fl, ss...)
		f.idle(f.eng)
		f.advance(time.Minute)
		return f
	},
}

func spawnsFields(t *testing.T, kid, called workflow.Flow[in, out]) *fieldRig {
	f := newFieldRig(t, newRig(t), kid.Name())
	par := workflow.Define("sf-par", func(ctx workflow.Ctx, v in) (int, error) {
		var ins []in
		for _, name := range fieldNames() {
			ins = append(ins, in{ID: name})
		}
		_, err := workflow.Spawn(ctx, "s", called, ins)
		return len(ins), err
	})
	f.worker(f.eng, defs(kid, par))
	h, err := par.Start(f.ctx, f.eng, in{ID: "p"}, workflow.Labels(map[string]string{"tenant": "acme"}))
	if err != nil {
		t.Fatal(err)
	}
	if _, err := h.Result(f.ctx); err != nil {
		t.Fatal(err)
	}
	return f
}

// An interceptor of a child or a tick finds in the request what the run will
// have, and a change of it reaches the run for the fields that may be changed
// and for no other. A field nobody thought of fails here.
func TestWhatAnInterceptorChangesOfAMadeRun(t *testing.T) {
	names := fieldNames()
	for _, name := range names[1:] {
		if _, ok := requestFields[name]; !ok {
			t.Errorf("StartRequest.%s has no row in requestFields: may an interceptor of a child or a tick change it?", name)
		}
	}
	if len(requestFields) > len(names)-1 {
		t.Errorf("requestFields has %d rows, StartRequest %d fields", len(requestFields), len(names)-1)
	}
	if t.Failed() {
		return
	}
	for way, start := range madeWays {
		t.Run(way, func(t *testing.T) {
			f := start(t)
			f.mu.Lock()
			defer f.mu.Unlock()
			plain := reflect.ValueOf(f.seen["none"])
			for _, name := range names {
				nr, ok := f.made[name]
				if !ok {
					t.Errorf("%s: no run was made", name)
					continue
				}
				want := f.seen[name]
				if c, ok := requestFields[name]; ok {
					set := false
					for _, w := range c.seen {
						set = set || w == way
					}
					if got := !plain.FieldByName(name).IsZero(); got != set {
						t.Errorf("%s: set in the request: %v, want %v", name, got, set)
					}
					if c.fixed == "" {
						reflect.ValueOf(&want).Elem().FieldByName(name).Set(reflect.ValueOf(c.to))
					}
				}
				if got := requestOf(nr, "sf-par"); !reflect.DeepEqual(got, want) {
					t.Errorf("%s changed: the run is\n%+v, want\n%+v", name, got, want)
				}
			}
		})
	}
}

// brokenNext are interceptors that do not simply return what next said. Each
// says what then becomes of a child, and how many runs a tick makes.
var brokenNext = map[string]struct {
	does    workflow.StartInterceptor
	refused bool // there is no child, and its parent fails; else it runs, in the next pass if not in this one
	ticks   int
}{
	"does not call next": {func(context.Context, workflow.StartRequest, startNext) (workflow.RunRef, error) {
		return workflow.RunRef{}, nil
	}, true, 0},
	"panics before next": {func(context.Context, workflow.StartRequest, startNext) (workflow.RunRef, error) {
		panic("before next")
	}, false, 1},
	"refuses": {func(context.Context, workflow.StartRequest, startNext) (workflow.RunRef, error) {
		return workflow.RunRef{}, errBlocked
	}, true, 0},
	"panics after next": {func(ctx context.Context, q workflow.StartRequest, next startNext) (workflow.RunRef, error) {
		_, _ = next(ctx, q)
		panic("after next")
	}, false, 1},
	"fails after next": {func(ctx context.Context, q workflow.StartRequest, next startNext) (workflow.RunRef, error) {
		_, _ = next(ctx, q)
		return workflow.RunRef{}, errBlocked
	}, true, 1},
	"calls next twice": {func(ctx context.Context, q workflow.StartRequest, next startNext) (workflow.RunRef, error) {
		first, err := next(ctx, q)
		again, err2 := next(ctx, q)
		if err != nil || err2 != nil || again != first || first.ID == "" {
			return workflow.RunRef{}, errBlocked
		}
		return first, nil
	}, false, 1},
	"hides what next said": {func(ctx context.Context, q workflow.StartRequest, next startNext) (workflow.RunRef, error) {
		_, _ = next(ctx, q)
		return workflow.RunRef{Flow: "other", ID: "other"}, nil
	}, false, 1},
}

// firstOf is does for the first start of flow; every other start goes on.
func firstOf(flow string, does workflow.StartInterceptor) engine.Option {
	var done atomic.Bool
	return engine.InterceptStart(func(ctx context.Context, q workflow.StartRequest, next startNext) (workflow.RunRef, error) {
		if q.Flow == flow && done.CompareAndSwap(false, true) {
			return does(ctx, q, next)
		}
		return next(ctx, q)
	})
}

// A child is refused by any error of the interceptor, also one after next. An
// interceptor that forgets next stops the parent, and no child exists. A panic gives
// the parent back, and the next pass starts the child.
func TestChildOfABrokenInterceptor(t *testing.T) {
	for name, c := range brokenNext {
		t.Run(name, func(t *testing.T) {
			r := newRig(t, firstOf("sf-one", c.does), engine.GiveBackDelay(20*time.Millisecond))
			kid := tickFlow("sf-one")
			par := workflow.Define("sf-call", func(ctx workflow.Ctx, v in) (out, error) { return workflow.Call(ctx, "k", kid, v) })
			r.worker(r.eng, defs(kid, par))
			h, err := par.Start(r.ctx, r.eng, in{ID: "a"})
			if err != nil {
				t.Fatal(err)
			}
			_, err = h.Result(r.ctx)
			runs := len(r.runsOf("sf-one"))
			if c.refused && (err == nil || runs != 0) || !c.refused && (err != nil || runs != 1) {
				t.Errorf("the parent ended with %v and has %d children; refused: %v", err, runs, c.refused)
			}
		})
	}
}

// Once next is entered, what a tick made counts and not what the interceptor
// says after it. Before that, an interceptor that says no, or forgets next, starts
// nothing, and one that panics leaves the tick due: it is made the next time.
func TestTickOfABrokenInterceptor(t *testing.T) {
	for name, c := range brokenNext {
		t.Run(name, func(t *testing.T) {
			r := newFakeRig(t, firstOf("sf-beat", c.does))
			fl := tickFlow("sf-beat")
			r.scheduled(r.eng, fl, workflow.Schedule(fl, "beat", everyMinute, in{ID: "x"}))
			r.idle(r.eng)
			for minute := range 2 {
				r.advance(time.Minute)
				if n := len(r.runsOf("sf-beat")); n != c.ticks+minute {
					t.Fatalf("%d runs after %d minutes, want %d", n, minute+1, c.ticks+minute)
				}
			}
			if said := strings.Contains(r.log.String(), "schedule tick failed; it is tried again"); said != (name == "panics before next") {
				t.Errorf("the log says that a tick is tried again: %v\n%s", said, r.log)
			}
		})
	}
}

// A tick whose write failed is made again, though the interceptor said that
// all was well.
func TestTickAgainWhenItsWriteFailed(t *testing.T) {
	r := newFakeRig(t)
	var failed atomic.Bool
	be := &hooked{Backend: r.be, create: func(ctx context.Context, runs ...backend.NewRun) ([]backend.Created, error) {
		if failed.CompareAndSwap(false, true) {
			return nil, errors.New("the store is away")
		}
		return r.be.Create(ctx, runs...)
	}}
	r.eng = r.engineOn(be, firstOf("sf-again", brokenNext["hides what next said"].does))
	fl := tickFlow("sf-again")
	r.scheduled(r.eng, fl, workflow.Schedule(fl, "beat", everyMinute, in{ID: "x"}))
	r.idle(r.eng)
	r.advance(time.Minute)
	if n := len(r.runsOf("sf-again")); n != 1 || !failed.Load() {
		t.Errorf("%d runs of the tick, its write failed once: %v", n, failed.Load())
	}
}

// panicCodec panics the first time it seals an input of flow.
type panicCodec struct {
	journal.Codec
	flow     string
	panicked atomic.Bool
}

func (c *panicCodec) Marshal(ctx context.Context, i journal.CodecInfo, v any) ([]byte, error) {
	if i.Flow == c.flow && i.Payload == journal.PayloadInput && c.panicked.CompareAndSwap(false, true) {
		panic("no key")
	}
	return c.Codec.Marshal(ctx, i, v)
}

// A tick whose codec panicked was not made, so it is made again and not taken for
// one that fired, whatever the interceptor says.
func TestTickAgainWhenItsCodecPanicked(t *testing.T) {
	passes := func(ctx context.Context, q workflow.StartRequest, next startNext) (workflow.RunRef, error) {
		return next(ctx, q)
	}
	hides := func(ctx context.Context, q workflow.StartRequest, next startNext) (ref workflow.RunRef, err error) {
		defer func() { _ = recover() }()
		return next(ctx, q)
	}
	for name, does := range map[string]workflow.StartInterceptor{"the interceptor passes it on": passes, "the interceptor recovers": hides} {
		t.Run(name, func(t *testing.T) {
			c := &panicCodec{Codec: codec.JSON(), flow: "sf-sealed"}
			r := newFakeRig(t, firstOf("sf-sealed", does), engine.Codec(c))
			fl := tickFlow("sf-sealed")
			r.scheduled(r.eng, fl, workflow.Schedule(fl, "beat", everyMinute, in{ID: "x"}))
			r.idle(r.eng)
			for minute := range 2 {
				r.advance(time.Minute)
				if n := len(r.runsOf("sf-sealed")); n != minute+1 || !c.panicked.Load() {
					t.Fatalf("%d runs after %d minutes, the codec panicked: %v", n, minute+1, c.panicked.Load())
				}
			}
		})
	}
}

// Labels given twice to one start are those of the second, as the doc of Labels says.
func TestLabelsGivenTwiceAreThoseOfTheSecond(t *testing.T) {
	r := newFakeRig(t)
	h, err := tickFlow("labelled").Start(r.ctx, r.eng, in{ID: "a"},
		workflow.Labels(map[string]string{"shop": "eu", "team": "a"}), workflow.Labels(map[string]string{"shop": "us"}))
	if err != nil {
		t.Fatal(err)
	}
	row, err := r.eng.Get(r.ctx, h.Ref())
	if err != nil || !maps.Equal(row.Labels, map[string]string{"shop": "us"}) {
		t.Errorf("the run has the labels %v, %v; want those of the second", row.Labels, err)
	}
}
