package contracttest

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/internal/seal"
	"github.com/ubgo/workflow/journal"
)

// host is a Host that keeps what it is asked and runs nothing.
type host struct {
	runs       map[string]workflow.StartRequest // by flow and key
	ids        map[string]workflow.RunID
	starts     []workflow.StartRequest
	origins    []seal.Origin // taken as a host takes it, at entry
	deliveries []workflow.Delivery
	outcome    workflow.Outcome
	infos      int
}

func newHost() *host {
	return &host{runs: map[string]workflow.StartRequest{}, ids: map[string]workflow.RunID{}}
}

func (*host) Sealed(seal.Token) {}

func (h *host) Start(ctx context.Context, r workflow.StartRequest) (workflow.RunRef, error) {
	h.starts, h.origins = append(h.starts, r), append(h.origins, seal.TakeStart(ctx, r.Flow, r.Key, r.Input))
	k := r.Flow + " " + r.Key
	if old, ok := h.runs[k]; ok && r.Key != "" {
		ref := workflow.RunRef{Flow: r.Flow, ID: h.ids[k]}
		if string(old.Input) != string(r.Input) {
			return ref, workflow.ErrKeyConflict
		}
		return ref, workflow.ErrExists
	}
	h.runs[k], h.ids[k] = r, workflow.RunID(fmt.Sprintf("r%d", len(h.starts)))
	return workflow.RunRef{Flow: r.Flow, ID: h.ids[k]}, nil
}

func (h *host) Deliver(_ context.Context, _ workflow.RunRef, d workflow.Delivery) error {
	h.deliveries = append(h.deliveries, d)
	return nil
}

func (h *host) Wait(context.Context, workflow.RunRef) (workflow.Outcome, error) {
	return h.outcome, nil
}

func (h *host) Info(_ context.Context, ref workflow.RunRef) (workflow.RunInfo, error) {
	h.infos++
	if ref.ID == "" {
		ref.ID = workflow.RunID(fmt.Sprintf("holder-%d", h.infos))
	}
	return workflow.RunInfo{Ref: ref}, nil
}

func (h *host) Cancel(context.Context, workflow.RunRef) error { return nil }

var order = workflow.Define("order", func(workflow.Ctx, int) (string, error) { return "", nil }, workflow.Version(3), workflow.Queue("slow"))

func TestStartRequest(t *testing.T) {
	h, at := newHost(), time.Unix(9, 0)
	sig := workflow.NewSignal[string]("paid").TypeName("Paid")
	hd, err := order.Start(bg, h, 42,
		workflow.Key("order-42"), workflow.KeepKey(), workflow.At(at), workflow.Priority(5), workflow.Labels(map[string]string{"a": "b"}),
		workflow.WithSignal(sig, "yes", workflow.DeliveryID("evt/1")))
	if err != nil {
		t.Fatal(err)
	}
	r := h.starts[0]
	got := fmt.Sprintf("%s v%d %s %s %v %v %d %s %v | %s %s %s %s",
		r.Flow, r.Version, r.Input, r.Key, r.KeepKey, r.At.Equal(at), r.Priority, r.Queue, r.Labels,
		r.Signal.Signal, r.Signal.Payload, r.Signal.ID, r.Signal.Writer)
	if want := `order v3 42 order-42 true true 5 slow map[a:b] | paid "yes" evt/1 string Paid`; got != want {
		t.Fatalf("%s\nwant %s", got, want)
	}
	if hd.Ref().ID != "r1" || h.origins[0].FromLibrary() || r.Writer != "order v3 (int)" {
		t.Fatalf("%+v %q", hd.Ref(), r.Writer)
	}
	if _, err := order.Start(bg, h, 42, workflow.Key("order-42"), workflow.Queue("fast")); !errors.Is(err, workflow.ErrExists) ||
		errors.Is(err, workflow.ErrKeyConflict) || h.starts[1].Queue != "fast" {
		t.Fatal(err)
	}
	if hd, err := order.Start(bg, h, 43, workflow.Key("order-42")); !errors.Is(err, workflow.ErrKeyConflict) || hd.Ref().ID != "r1" {
		t.Fatal(err)
	}
	if v := workflow.Ref[int, string]("order").Version(); v != 0 {
		t.Fatalf("a Ref names version %d", v)
	}
}

func TestStartRefusals(t *testing.T) {
	h := newHost()
	starts := map[string]func() error{
		"a reserved key": func() error { _, err := order.Start(bg, h, 1, workflow.Key("~schedule/x")); return err },
		"a bad delivery id": func() error {
			_, err := order.Start(bg, h, 1, workflow.WithSignal(workflow.NewSignal[int]("s"), 1, workflow.DeliveryID("a b")))
			return err
		},
		"a flow never defined": func() error { _, err := workflow.Flow[int, int]{}.Start(bg, h, 1); return err },
		"version 0":            func() error { return startBad(h, workflow.Version(0)) },
		"UpgradeFrom above":    func() error { return startBad(h, workflow.Version(2), workflow.UpgradeFrom(2)) },
		"ContinueFrom below 1": func() error { return startBad(h, workflow.Version(2), workflow.ContinueFrom(-1)) },
		"one signal, two types": func() error {
			return startBad(h, workflow.Accepts(workflow.NewSignal[int]("s"), workflow.NewSignal[string]("s")))
		},
		"a bad signal name": func() error { return startBad(h, workflow.Accepts(workflow.NewSignal[int]("a b"))) },
		"a bad flow name": func() error {
			_, err := workflow.Define("a/b", func(workflow.Ctx, int) (int, error) { return 0, nil }).Start(bg, h, 1)
			return err
		},
		"a send with a bad name": func() error { return workflow.Send(bg, h, order.Key("k"), workflow.NewSignal[int]("a#b"), 1) },
		"a send of a group's own signal": func() error {
			return workflow.Send(bg, h, order.Key("k"), workflow.Group[int]{}.Done(), workflow.GroupResult[int]{})
		},
		"a handle that names nothing": func() error { return workflow.Handle[int]{}.Cancel(bg) },
		"another flow's ref": func() error {
			_, err := order.Attach(h, workflow.RunRef{Flow: "other", ID: "r"}).Result(bg)
			return err
		},
	}
	for name, start := range starts {
		if err := start(); !errors.Is(err, workflow.ErrMisuse) {
			t.Errorf("%s: %v", name, err)
		}
	}
	if len(h.starts)+len(h.deliveries) != 0 {
		t.Fatal("a refused start reached the host")
	}
}

func startBad(h workflow.Host, opts ...workflow.DefineOption) error {
	fl := workflow.Define("bad", func(workflow.Ctx, int) (int, error) { return 0, nil }, opts...)
	if fl.Err() == nil {
		return errors.New("Define found nothing")
	}
	_, err := fl.Start(bg, h, 1)
	return err
}

// A start or send made inside a call is keyed by the call and by what it
// carries, so the call run again finds the run it started.
func TestStartsAndSendsInsideACall(t *testing.T) {
	h, tries := newHost(), 0
	sig := workflow.NewSignal[string]("go")
	fl := workflow.Define("f", func(ctx workflow.Ctx, _ int) (int, error) {
		return workflow.Run(ctx, "notify", func(ctx context.Context) (int, error) {
			tries++
			var refs []workflow.RunID
			for i, in := range []int{1, 1, 2} {
				hd, err := order.Start(ctx, h, in)
				if i == 1 && errors.Is(err, workflow.ErrExists) { // the run of the first
					err = nil
				}
				if err != nil {
					return 0, err
				}
				refs = append(refs, hd.Ref().ID)
			}
			if refs[0] != refs[1] || refs[0] == refs[2] {
				return 0, fmt.Errorf("refs %v", refs)
			}
			for _, v := range []string{"a", "b", "a"} {
				if err := workflow.Send(ctx, h, order.Key("k"), sig, v); err != nil {
					return 0, err
				}
			}
			if tries == 1 {
				return 0, errors.New("the reply was lost")
			}
			return 0, nil
		}, workflow.Retry(workflow.RetryPolicy{Attempts: 2}))
	})
	if _, err := workflow.RunInline(bg, fl, 0); err != nil {
		t.Fatal(err)
	}
	if len(h.runs) != 2 || len(h.starts) != 6 || !h.starts[0].KeepKey || !h.origins[0].FromLibrary() ||
		!strings.Contains(h.starts[0].Key, "/notify~a1/start/order/") {
		t.Fatalf("%d runs of %d starts, first %+v", len(h.runs), len(h.starts), h.starts[0])
	}
	ids := map[string]int{}
	for _, d := range h.deliveries {
		ids[d.ID]++
	}
	if len(h.deliveries) != 6 || len(ids) != 3 {
		t.Fatalf("%d sends under ids %v", len(h.deliveries), ids)
	}
}

// A plain job's body is one call: its starts are keyed from the body key, the
// same on every try.
func TestJobBodyStarts(t *testing.T) {
	h, tries := newHost(), 0
	job := workflow.Define("job", func(ctx workflow.Ctx, _ int) (int, error) {
		if _, err := order.Start(ctx, h, 7); err != nil {
			return 0, err
		}
		if tries++; tries < 3 {
			return 0, errors.New("later")
		}
		return tries, nil
	}, workflow.JobRetry(workflow.RetryPolicy{Attempts: 3}))
	if _, err := workflow.RunInline(bg, job, 0); err != nil {
		t.Fatal(err)
	}
	if len(h.runs) != 1 || !strings.Contains(h.starts[0].Key, "/~body/start/order/") {
		t.Fatalf("%d runs, key %s", len(h.runs), h.starts[0].Key)
	}
}

func TestDryRunNeverReachesAHost(t *testing.T) {
	h := newHost()
	fl := workflow.Define("f", func(ctx workflow.Ctx, _ int) (int, error) {
		return workflow.Run(ctx, "x", func(ctx context.Context) (int, error) {
			_, e1 := order.Start(ctx, h, 1)
			e2 := workflow.Send(ctx, h, order.Key("k"), workflow.NewSignal[int]("s"), 1)
			e3 := order.Attach(h, workflow.RunRef{ID: "r"}).Cancel(ctx)
			for _, err := range []error{e1, e2, e3} {
				if !errors.Is(err, workflow.ErrNoDryRun) {
					return 0, fmt.Errorf("got %w", err)
				}
			}
			return 0, nil
		}, workflow.ReadOnly())
	})
	if _, err := workflow.RunInline(bg, fl, 0, workflow.DryRun()); err != nil || len(h.starts) > 0 {
		t.Fatal(err)
	}
}

func TestHandle(t *testing.T) {
	h := newHost()
	errDeclined := errors.New("declined")
	codes := workflow.NewErrorCodes().MustRegister("pay/declined", errDeclined)
	hd := order.Attach(h, order.Key("k"))
	if i, err := hd.Info(bg); err != nil || i.Ref.ID != "holder-1" {
		t.Fatal(i, err)
	}
	copied := hd
	if i, _ := copied.Info(bg); i.Ref.ID != "holder-1" || hd.Ref().ID != "holder-1" {
		t.Fatalf("a handle by key moved to %s", i.Ref)
	}
	h.outcome = workflow.Outcome{Status: workflow.StatusDone, Output: []byte(`"ok"`)}
	if out, err := hd.Final(bg); err != nil || out != "ok" {
		t.Fatal(out, err)
	}
	h.outcome.Output = []byte(`7`)
	if _, err := hd.Result(bg); !errors.Is(err, workflow.ErrDecode) {
		t.Fatal(err)
	}
	var re *workflow.RunError
	h.outcome = workflow.Outcome{Status: workflow.StatusFailed, Error: "charge#0: declined", Code: "pay/declined+permanent", Codes: codes}
	if _, err := hd.Result(bg); !errors.As(err, &re) || !re.Resumable || !errors.Is(err, errDeclined) || !workflow.IsPermanent(err) ||
		err.Error() != "charge#0: declined" {
		t.Fatalf("%#v", err)
	}
	h.outcome = workflow.Outcome{Status: workflow.StatusCancelled, Code: "cancelled+timeout", Error: "too long"}
	if _, err := hd.Final(bg); !errors.As(err, &re) || re.Resumable || !errors.Is(err, workflow.ErrCancelled) || !errors.Is(err, workflow.ErrTimeout) {
		t.Fatal(err)
	}
	h.outcome = workflow.Outcome{Status: workflow.StatusChanged, Error: "x"}
	if _, err := hd.Result(bg); !errors.Is(err, workflow.ErrChanged) {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(bg, 10*time.Millisecond)
	defer cancel()
	if _, err := hd.Final(ctx); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("Final of a changed run: %v", err)
	}
	why, stop := context.WithCancelCause(bg)
	stop(errDeclined)
	if _, err := hd.Final(why); !errors.Is(err, errDeclined) {
		t.Fatalf("Final says %v, and not why its ctx ended, as Result does", err)
	}
}

var errCutRead = errors.New("driver: the query was cancelled")

// cutHost and cutStore read as a database does: once ctx has ended, a read fails with an
// error of its driver, which does not say why.
type cutHost struct{ *host }

func (h cutHost) Wait(ctx context.Context, ref workflow.RunRef) (workflow.Outcome, error) {
	if ctx.Err() != nil {
		return workflow.Outcome{}, errCutRead
	}
	return h.host.Wait(ctx, ref)
}

type cutStore struct {
	journal.InlineStore
	settled func() // called when a pass has ended
}

func (s cutStore) Settle(ctx context.Context, l journal.Lease, set journal.Settlement) ([]journal.Change, error) {
	changes, err := s.InlineStore.Settle(ctx, l, set)
	s.settled()
	return changes, err
}

func (s cutStore) Begin(ctx context.Context, req journal.BeginRequest) (journal.Begun, error) {
	if ctx.Err() != nil {
		return journal.Begun{}, errCutRead
	}
	return s.InlineStore.Begin(ctx, req)
}

func (s cutStore) View(ctx context.Context, run workflow.RunID) (journal.View, error) {
	if ctx.Err() != nil {
		return journal.View{}, errCutRead
	}
	return s.InlineStore.View(ctx, run)
}

// A wait whose read the end of its ctx cut off says why the ctx ended, and what the driver said.
func TestAReadThatWasCutOffSaysWhy(t *testing.T) {
	named := workflow.RunIDOf("cut")
	for name, wait := range map[string]func(ctx context.Context, stop func()) error{
		"Final": func(ctx context.Context, stop func()) error {
			hd := order.Attach(cutHost{&host{}}, workflow.RunRef{Flow: "order", ID: "r"})
			stop()
			_, err := hd.Final(ctx)
			return err
		},
		"RunInline before the run": func(ctx context.Context, stop func()) error {
			stop()
			_, err := workflow.RunInline(ctx, order, 1, workflow.Store(cutStore{InlineStore: journal.NewMemoryJournal()}), named)
			return err
		},
		"RunInline without a name": func(ctx context.Context, stop func()) error {
			stop()
			_, err := workflow.RunInline(ctx, order, 1, workflow.Store(cutStore{InlineStore: journal.NewMemoryJournal()}))
			return err
		},
		"RunInline after the run": func(ctx context.Context, stop func()) error {
			_, err := workflow.RunInline(ctx, order, 1, workflow.Store(cutStore{journal.NewMemoryJournal(), stop}), named)
			return err
		},
	} {
		ctx, stop := context.WithCancelCause(bg)
		if err := wait(ctx, func() { stop(errDeclined) }); !errors.Is(err, errDeclined) || !errors.Is(err, errCutRead) {
			t.Errorf("%s says %v, want why its ctx ended and what the driver said", name, err)
		}
	}
}

// A dry run never runs a plain job's body for real: the body has no dry form.
func TestDryRunOfAPlainJob(t *testing.T) {
	charged := 0
	fl := workflow.Define("charge-card", func(ctx workflow.Ctx, in string) (string, error) {
		if _, ok := workflow.CallKey(ctx); !ok {
			return "", errors.New("no key")
		}
		charged++
		return "charged", nil
	})
	out, err := workflow.RunInline(bg, fl, "x", workflow.DryRun())
	if charged != 0 || !errors.Is(err, workflow.ErrNoDryRun) {
		t.Fatalf("a rehearsal charged the card: %q %v, charged %d", out, err, charged)
	}
}
