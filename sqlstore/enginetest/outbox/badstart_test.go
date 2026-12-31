package outboxtest

import (
	"context"
	"errors"
	"strings"
	"testing"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/engine"
	"github.com/ubgo/workflow/sqlstore/enginetest"
	"github.com/ubgo/workflow/sqlstore/outbox"
)

// refusing is a host that refuses the start whose input has id, with a text of its own.
type refusing struct {
	workflow.Host
	id, text string
}

func (h *refusing) Start(ctx context.Context, req workflow.StartRequest) (workflow.RunRef, error) {
	if strings.Contains(string(req.Input), h.id) {
		return workflow.RunRef{}, errors.New(h.text)
	}
	return h.Host.Start(ctx, req)
}

// besideABadOne writes an entry whose start fails on host and a good one behind it, and
// flushes once. The good one must be gone, and the bad one dead with a text that has want.
func besideABadOne(t *testing.T, r *rig, host workflow.Host, want string, opts ...outbox.RelayOption) {
	t.Helper()
	bad := r.write(t, true, ship, order{Test: t.Name(), ID: "bad-one"})
	r.write(t, true, ship, order{Test: t.Name(), ID: "good-one"})
	opts = append(opts, outbox.WithMaxAttempts(1))
	relay, err := r.ob.NewRelay(host, []outbox.Route{outbox.Target(ship)}, opts...)
	if err != nil {
		t.Fatal(err)
	}
	if n, err := relay.Flush(r.ctx); err != nil || n != 1 {
		t.Errorf("the flush: %d entries done, %v; want the good one", n, err)
	}
	if n := r.pending(t); n != 1 {
		t.Errorf("%d entries left, want the bad one alone", n)
	}
	dead, err := r.ob.ListDead(r.ctx, outbox.DeadQuery{})
	if err != nil {
		t.Fatal(err)
	}
	if len(dead) != 1 || dead[0].ID != bad || !strings.Contains(dead[0].LastErr, want) {
		t.Errorf("dead: %+v, want the bad entry with %q", dead, want)
	}
}

// The text of a failed start is somebody else's: Postgres keeps no cut-off letter and no
// zero byte. The failure counts all the same, and the entries behind it are relayed.
// The app still hears of the error as it was.
func TestAnErrorTextStopsNoOtherEntry(t *testing.T) {
	for name, c := range map[string]struct{ text, want string }{
		"plain":            {"the shop said no", "the shop said no"},
		"a cut-off letter": {"the shop said: caf\xc3", "the shop said: caf\uFFFD"},
		"a zero byte":      {"bad name \x00!", "bad name \uFFFD!"},
	} {
		t.Run(name, func(t *testing.T) {
			enginetest.Each(t, func(t *testing.T, e enginetest.Engine) {
				r := newRig(t, e)
				heard := ""
				onDead := outbox.WithOnDead(func(_ context.Context, _ outbox.DeadEntry, cause error) { heard = cause.Error() })
				besideABadOne(t, r, &refusing{Host: r.eng, id: "bad-one", text: c.text}, c.want, onDead)
				if heard != c.text {
					t.Errorf("OnDead heard %q, want %q", heard, c.text)
				}
			})
		})
	}
}

// A text that the database refuses for a reason nobody foresaw costs the text, not the
// count: a rule on the column stands for such a reason.
func TestARefusedErrorTextStillCounts(t *testing.T) {
	enginetest.Each(t, func(t *testing.T, e enginetest.Engine) {
		r := newRig(t, e)
		rule := "ALTER TABLE " + r.table() + " ADD CHECK (last_err NOT LIKE '%odd%')"
		if e.Name != "postgres" {
			rule = "CREATE TRIGGER no_odd BEFORE UPDATE ON " + r.table() + " WHEN NEW.last_err LIKE '%odd%' BEGIN SELECT RAISE(ABORT, 'refused'); END"
		}
		if _, err := r.st.DB().ExecContext(r.ctx, rule); err != nil {
			t.Fatal(err)
		}
		besideABadOne(t, r, &refusing{Host: r.eng, id: "bad-one", text: "an odd text"}, "the database refused the text")
	})
}

// A start runs code of the app on the goroutine of the relay. A panic there is a failed
// start of that entry; it does not end the process. The same goes for a panic in OnDead.
func TestAPanicInAStartStopsNoOtherEntry(t *testing.T) {
	enginetest.Each(t, func(t *testing.T, e enginetest.Engine) {
		r := newRig(t, e)
		host := engine.New(r.st.Backend(), engine.InterceptStart(
			func(ctx context.Context, req workflow.StartRequest, next func(context.Context, workflow.StartRequest) (workflow.RunRef, error)) (workflow.RunRef, error) {
				if strings.Contains(string(req.Input), "bad-one") {
					panic("the interceptor has a bug")
				}
				return next(ctx, req)
			}))
		told := 0
		onDead := outbox.WithOnDead(func(context.Context, outbox.DeadEntry, error) { told++; panic("and so has this") })
		besideABadOne(t, r, host, "panicked: the interceptor has a bug", onDead)
		if told != 1 {
			t.Errorf("OnDead was called %d times, want once", told)
		}
	})
}
