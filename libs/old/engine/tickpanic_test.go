package engine_test

import (
	"context"
	"strings"
	"testing"
	"time"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/codec"
	"github.com/ubgo/workflow/engine"
	"github.com/ubgo/workflow/journal"
)

// noKeyFor is a codec that has no key for one flow, and panics each time it seals an
// input of it.
type noKeyFor struct {
	journal.Codec
	flow string
}

func (c noKeyFor) Marshal(ctx context.Context, i journal.CodecInfo, v any) ([]byte, error) {
	if i.Flow == c.flow && i.Payload == journal.PayloadInput {
		panic("no key for flow " + i.Flow)
	}
	return c.Codec.Marshal(ctx, i, v)
}

// Two schedules are due at the same minute, and the codec panics for the flow of the
// first at every try. The other one fires each minute all the same, and the log names
// the schedule that cannot.
func TestACodecThatPanicsForOneScheduleStopsNoOther(t *testing.T) {
	passes := func(ctx context.Context, q workflow.StartRequest, next startNext) (workflow.RunRef, error) {
		return next(ctx, q)
	}
	for name, opts := range map[string][]engine.Option{"no interceptor": nil, "with an interceptor": {engine.InterceptStart(passes)}} {
		t.Run(name, func(t *testing.T) {
			r := newFakeRig(t, append(opts, engine.Codec(noKeyFor{codec.JSON(), "tp-a"}))...)
			first, second := tickFlow("tp-a"), tickFlow("tp-b")
			w := r.eng.Worker()
			if err := w.Register(first, second); err != nil {
				t.Fatal(err)
			}
			if err := w.Schedule(workflow.Schedule(first, "sealed", everyMinute, in{ID: "x"}), workflow.Schedule(second, "beat", everyMinute, in{ID: "y"})); err != nil {
				t.Fatal(err)
			}
			r.run(w)
			r.idle(r.eng)
			for minute := range 2 { // a worker with a tick that fails is never idle
				r.fk.Advance(time.Minute)
				r.eventually("the tick of the other schedule", func() bool {
					r.fk.Advance(20 * time.Millisecond) // the next look of the worker, whenever it began to wait
					return len(r.runsOf("tp-b")) == minute+1
				})
			}
			if n := len(r.runsOf("tp-a")); n != 0 {
				t.Errorf("%d runs of the flow that the codec has no key for", n)
			}
			for _, part := range []string{`"schedule":"sealed"`, "no key for flow tp-a"} {
				if !strings.Contains(r.log.String(), part) {
					t.Errorf("the log does not say %s:\n%s", part, r.log)
				}
			}
		})
	}
}
