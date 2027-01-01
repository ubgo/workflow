package outboxtest

import (
	"context"
	"errors"
	"runtime"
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

// stopping is a host whose first start ends the ctx of the relay.
type stopping struct {
	workflow.Host
	stop context.CancelFunc
}

func (h *stopping) Start(ctx context.Context, req workflow.StartRequest) (workflow.RunRef, error) {
	ref, err := h.Host.Start(ctx, req)
	h.stop()
	return ref, err
}

// A Flush whose ctx ends before it is through says so: entries that are due are left.
func TestAFlushThatWasCutOffSaysSo(t *testing.T) {
	enginetest.Each(t, func(t *testing.T, e enginetest.Engine) {
		r := newRig(t, e)
		for _, id := range []string{"first", "second"} {
			r.write(t, true, ship, order{Test: t.Name(), ID: id})
		}
		ctx, stop := context.WithCancel(r.ctx)
		defer stop()
		relay, err := r.ob.NewRelay(&stopping{Host: r.eng, stop: stop}, []outbox.Route{outbox.Target(ship)})
		if err != nil {
			t.Fatal(err)
		}
		if n, err := relay.Flush(ctx); n != 1 || !errors.Is(err, context.Canceled) || r.pending(t) != 1 {
			t.Errorf("the flush: %d entries done, %v, %d left; want 1, that the ctx ended, and 1", n, err, r.pending(t))
		}
	})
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

// A start runs code of the app. A panic there is a failed start of that entry; it does
// not end the process. Code that ends its goroutine, as FailNow of a test does, does not
// end the relay either. The same goes for both in OnDead.
func TestAStartThatDoesNotReturnStopsNoOtherEntry(t *testing.T) {
	for name, c := range map[string]struct {
		end  func()
		want string
	}{
		"a panic":     {func() { panic("the interceptor has a bug") }, "panicked: the interceptor has a bug"},
		"its own end": {runtime.Goexit, "ended its goroutine"},
	} {
		t.Run(name, func(t *testing.T) {
			enginetest.Each(t, func(t *testing.T, e enginetest.Engine) {
				r := newRig(t, e)
				host := engine.New(r.st.Backend(), engine.InterceptStart(
					func(ctx context.Context, req workflow.StartRequest, next func(context.Context, workflow.StartRequest) (workflow.RunRef, error)) (workflow.RunRef, error) {
						if strings.Contains(string(req.Input), "bad-one") {
							c.end()
						}
						return next(ctx, req)
					}))
				told := 0
				onDead := outbox.WithOnDead(func(context.Context, outbox.DeadEntry, error) { told++; c.end() })
				besideABadOne(t, r, host, c.want, onDead)
				if told != 1 {
					t.Errorf("OnDead was called %d times, want once", told)
				}
			})
		})
	}
}

// An entry whose input gives a limit key that no run may have, written by a trigger or an
// older program, is dead at its first start, without WithMaxAttempts too. The entry
// behind it starts its run. Write itself refuses such an input.
func TestAnEntryWithNoLimitKeyIsDeadAtOnce(t *testing.T) {
	enginetest.Each(t, func(t *testing.T, e enginetest.Engine) {
		r := newRig(t, e)
		limited := ship.LimitBy(5, func(o order) string { return strings.TrimPrefix(o.ID, "guest") })
		bad := r.write(t, true, ship, order{Test: t.Name(), ID: "guest"})
		r.write(t, true, ship, order{Test: t.Name(), ID: "good-one"})
		relay, err := r.ob.NewRelay(r.eng, []outbox.Route{outbox.Target(limited)})
		if err != nil {
			t.Fatal(err)
		}
		if n, err := relay.Flush(r.ctx); err != nil || n != 1 {
			t.Errorf("the flush: %d entries done, %v; want the good one", n, err)
		}
		dead, err := r.ob.ListDead(r.ctx, outbox.DeadQuery{})
		if err != nil || len(dead) != 1 || dead[0].ID != bad || !strings.Contains(dead[0].LastErr, "the limit key is empty") {
			t.Errorf("dead: %+v, %v; want the entry of the guest, and why", dead, err)
		}
		tx, err := r.st.DB().BeginTx(r.ctx, nil)
		if err != nil {
			t.Fatal(err)
		}
		defer func() { _ = tx.Rollback() }()
		if _, err := outbox.Write(r.ctx, r.ob, tx, limited, order{Test: t.Name(), ID: "guest"}); !errors.Is(err, workflow.ErrMisuse) {
			t.Errorf("Write: %v, want ErrMisuse", err)
		}
	})
}
