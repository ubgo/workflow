// Command operations is a morning at a shop's desk: Maria finds the runs that
// stopped, looks why, and puts each right, with the command "workflow" and with
// a few lines of Go. It is the code of docs/guides/operations.md.
//
// The commands go over HTTP to the shop's own admin handler, as from a
// terminal. The store is memory and the clock is moved by hand.
package main

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log"
	"net/http"
	"net/http/httptest"
	"os"
	"strings"
	"sync"
	"time"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/admin"
	"github.com/ubgo/workflow/cli"
	"github.com/ubgo/workflow/clock"
	"github.com/ubgo/workflow/engine"
	"github.com/ubgo/workflow/engine/backend"
	"github.com/ubgo/workflow/journal"
	"github.com/ubgo/workflow/memory"
	"github.com/ubgo/workflow/undo"
)

// Order is what somebody bought.
type Order struct {
	ID    string `json:"id"`
	Euros int    `json:"euros"`
}

// Packed says who packed an order.
var Packed = workflow.NewSignal[string]("packed")

// did collects what the world outside was asked to do. The worker writes it
// while a command prints, so it is shown after the command.
type did struct {
	mu    sync.Mutex
	lines []string
}

func (d *did) add(format string, args ...any) {
	d.mu.Lock()
	defer d.mu.Unlock()
	d.lines = append(d.lines, fmt.Sprintf(format, args...))
}

func (d *did) show(w io.Writer) {
	d.mu.Lock()
	defer d.mu.Unlock()
	for _, line := range d.lines {
		fmt.Fprintln(w, line)
	}
	d.lines = nil
}

// Bank takes money and gives it back.
type Bank struct{ did *did }

func (*Bank) Name() string { return "bank.charge" }

// CanUndo implements undo.Undoer.
func (*Bank) CanUndo() bool { return true }

// Run implements workflow.Action.
func (b *Bank) Run(ctx context.Context, o Order) (string, error) {
	key, ok := workflow.CallKey(ctx)
	if !ok {
		return "", errors.New("bank.charge: called outside a flow, so there is no key")
	}
	b.request(key, "took %d EUR for %s", o.Euros, o.ID)
	return "paid-" + o.ID, nil
}

// request stands for a request to the bank, which does the work of a key once.
func (b *Bank) request(_, format string, args ...any) { b.did.add("bank: "+format, args...) }

// Keyed implements workflow.Keyed: the bank knows a key it has seen.
func (*Bank) Keyed() bool { return true }

// Undo gives the money back.
func (b *Bank) Undo(ctx context.Context, o Order, _ string) error {
	key, ok := workflow.CallKey(ctx)
	if !ok {
		return errors.New("undo bank.charge: called outside a flow, so there is no key")
	}
	b.request(key, "gave %d EUR back for %s", o.Euros, o.ID)
	return nil
}

// Courier brings parcels, when it has a driver. It takes no key, so before a
// second try somebody must ask it what became of the first. An action for a
// provider that takes keys sends workflow.CallKey, as Bank does.
type Courier struct {
	did  *did
	down bool
}

func (*Courier) Name() string { return "courier.book" }

// Run implements workflow.Action.
func (c *Courier) Run(_ context.Context, o Order) (string, error) {
	if c.down {
		return "", errors.New("no driver today")
	}
	c.did.add("courier: booked for %s", o.ID)
	return "parcel-" + o.ID, nil
}

// orderV1 takes the money, waits for the packer and books the courier. At most
// a hundred orders are open at once.
func orderV1(bank *Bank, courier *Courier) workflow.Flow[Order, string] {
	return workflow.Define("order", func(ctx workflow.Ctx, o Order) (string, error) {
		if _, err := workflow.Do(ctx, "charge", bank, o); err != nil {
			return "", err
		}
		if _, err := workflow.Wait(ctx, "packed", Packed); err != nil {
			return "", err
		}
		return workflow.Do(ctx, "courier", courier, o)
	}, workflow.Accepts(Packed)).LimitBy(100, func(Order) string { return "open-orders" })
}

// orderV2 writes a note for the packer first. version says what number it was
// deployed with: somebody forgot to raise it once.
func orderV2(bank *Bank, courier *Courier, version int) workflow.Flow[Order, string] {
	return workflow.Define("order", func(ctx workflow.Ctx, o Order) (string, error) {
		if err := workflow.Event(ctx, "note", "add a gift card"); err != nil {
			return "", err
		}
		if _, err := workflow.Do(ctx, "charge", bank, o); err != nil {
			return "", err
		}
		if _, err := workflow.Wait(ctx, "packed", Packed); err != nil {
			return "", err
		}
		return workflow.Do(ctx, "courier", courier, o)
	}, workflow.Version(version), workflow.Accepts(Packed)).LimitBy(100, func(Order) string { return "open-orders" })
}

// snippet:handler
// adminHandler is the shop's admin, under /admin of its web server. allowed is the
// shop's own login: it names the person of a request, or returns an error.
func adminHandler(eng *engine.Engine, allowed func(*http.Request) (string, error), cursorKey []byte) (http.Handler, error) {
	return admin.NewHandler(admin.New(eng), admin.Auth[string]{
		Identify: allowed,
		Authorize: func(_ context.Context, r admin.Request[string]) error {
			if r.Action.ReadOnly() || r.Who == "maria" {
				return nil // everybody at the desk may look, only Maria may change
			}
			return errors.New("only maria changes runs")
		},
		Name: func(person string) string { return person },
	}, admin.WithCursorKey(cursorKey))
}

// snippet:end

var monday = time.Date(2027, 1, 4, 9, 0, 0, 0, time.UTC)

// shop is the running program: one worker, and the admin over HTTP.
type shop struct {
	w    io.Writer
	clk  *clock.Fake
	be   *memory.Backend
	eng  *engine.Engine
	stop func() error
	url  string
	seen string // the mark that the last preview printed

	did     *did
	bank    *Bank
	courier *Courier
}

// deploy stops the worker that runs and starts one with defs.
func (s *shop) deploy(ctx context.Context, defs ...workflow.Definition) error {
	if s.stop != nil {
		if err := s.stop(); err != nil {
			return err
		}
	}
	s.eng = engine.New(s.be, engine.Clock(s.clk), engine.Node("desk-1"), engine.Logger(nil))
	worker := s.eng.Worker()
	if err := worker.Register(defs...); err != nil {
		return err
	}
	ended := make(chan error, 1)
	go func() { ended <- worker.Start(context.WithoutCancel(ctx)) }()
	s.stop = func() error { return errors.Join(worker.Drain(ctx), <-ended) }
	return s.eng.Idle(ctx)
}

// cmd runs one command of the program "workflow" and prints it.
func (s *shop) cmd(ctx context.Context, args ...string) error {
	fmt.Fprint(s.w, "$ workflow")
	for _, a := range args {
		if strings.Contains(a, `"`) {
			a = "'" + a + "'" // as a shell wants it
		}
		fmt.Fprint(s.w, " ", a)
	}
	fmt.Fprintln(s.w)
	env := map[string]string{cli.EnvURL: s.url, cli.EnvToken: "maria"}
	var out strings.Builder
	opts := cli.Options{Stdout: io.MultiWriter(s.w, &out), Stderr: s.w, Getenv: func(k string) string { return env[k] }}
	if code := cli.Run(ctx, args, opts); code != cli.ExitOK {
		fmt.Fprintf(s.w, "(exit code %d)\n", code)
	}
	if _, after, ok := strings.Cut(out.String(), "--seen "); ok {
		s.seen, _, _ = strings.Cut(after, " ") // a person copies it
	}
	return s.idle(ctx)
}

// idle waits until the worker has nothing to do, and shows what it did.
func (s *shop) idle(ctx context.Context) error {
	err := s.eng.Idle(ctx)
	s.did.show(s.w)
	return err
}

// cmds runs several, and stops at the first that breaks the example.
func (s *shop) cmds(ctx context.Context, lines ...[]string) error {
	for _, args := range lines {
		if err := s.cmd(ctx, args...); err != nil {
			return err
		}
	}
	return nil
}

func (s *shop) say(what string) { fmt.Fprintln(s.w, "-- "+what) }

// buy starts an order and returns its run's id.
func (s *shop) buy(ctx context.Context, id string, euros int) (string, error) {
	run, err := orderV1(s.bank, s.courier).Start(ctx, s.eng, Order{ID: id, Euros: euros}, workflow.Key(id))
	if err != nil {
		return "", err
	}
	return string(run.Ref().ID), s.idle(ctx)
}

// handler serves the admin of the engine that runs now.
func (s *shop) handler() http.Handler {
	login := func(r *http.Request) (string, error) {
		person, ok := strings.CutPrefix(r.Header.Get("Authorization"), "Bearer ")
		if !ok {
			return "", errors.New("who are you?")
		}
		return person, nil // a real one looks the token up
	}
	return http.StripPrefix("/admin", http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		h, err := adminHandler(s.eng, login, []byte("32 random bytes, kept as a secret"))
		if err != nil {
			http.Error(w, err.Error(), http.StatusInternalServerError)
			return
		}
		h.ServeHTTP(w, r)
	}))
}

func run(ctx context.Context, w io.Writer) (err error) {
	clk := clock.NewFake(monday)
	s := &shop{w: w, be: memory.New(memory.WithClock(clk)), clk: clk, did: &did{}}
	s.bank, s.courier = &Bank{s.did}, &Courier{did: s.did}
	if err := s.deploy(ctx, orderV1(s.bank, s.courier)); err != nil {
		return err
	}
	defer func() { err = errors.Join(err, s.stop()) }()
	srv := httptest.NewServer(s.handler())
	defer srv.Close()
	s.url = srv.URL + "/admin"
	for _, part := range []struct {
		name string
		fn   func(context.Context) error
	}{{"failed", s.failed}, {"changed", s.changed}, {"pause", s.pauseAndMove}, {"limit", s.limit}, {"cancel", s.cancel}} {
		fmt.Fprintln(w, "==", part.name)
		if err := part.fn(ctx); err != nil {
			return fmt.Errorf("%s: %w", part.name, err)
		}
		clk.Advance(time.Hour)
	}
	return nil
}

// failed is Alice's lamp: the courier has no driver, then it has one, and
// at last she sends the lamp back.
func (s *shop) failed(ctx context.Context) error {
	s.courier.down = true
	lamp, err := s.buy(ctx, "order-1", 40)
	if err != nil {
		return err
	}
	if err := s.cmds(ctx, []string{"send", lamp, "packed", `"bob"`}, []string{"failures"}, []string{"inspect", lamp},
		[]string{"reset", lamp, "--from", "courier#0", "--preview"}); err != nil {
		return err
	}
	s.courier.down = false
	s.say("the courier has a driver again")
	if err := s.cmds(ctx, []string{"reset", lamp, "--from", "courier#0", "--seen", s.seen}, []string{"runs", "--status", "done"}); err != nil {
		return err
	}
	s.say("Alice sends the lamp back")
	return s.undo(ctx, s.be.Inline(), workflow.RunID(lamp))
}

func (s *shop) undo(ctx context.Context, store journal.InlineStore, lamp workflow.RunID) error {
	bank, w := s.bank, s.w
	// snippet:undo
	charge, _ := undo.Undoable(bank) // false when the action has no Undo
	actions := []undo.Action{charge}

	_, err := undo.Plan(ctx, store, lamp, actions)
	var not *undo.NotCoveredError
	if errors.As(err, &not) {
		fmt.Fprintln(w, "not covered:", not.Keys)
	}

	// Somebody called the courier about both tries, so pass over them.
	done, err := undo.Run(ctx, store, lamp, actions, undo.Skip("a1/courier#0", "courier#0"))
	fmt.Fprintln(w, "undone:", done.Undone, "error:", err)
	// snippet:end
	s.did.show(w)
	return err
}

// changed is Bob's order: a new call was added and the version was not raised.
func (s *shop) changed(ctx context.Context) error {
	book, err := s.buy(ctx, "order-2", 15)
	if err != nil {
		return err
	}
	s.say("a deploy with one call more, still called version 1")
	if err := s.deploy(ctx, orderV2(s.bank, s.courier, 1)); err != nil {
		return err
	}
	if err := s.cmds(ctx, []string{"send", book, "packed", `"bob"`}, []string{"changed"}, []string{"inspect", book}); err != nil {
		return err
	}
	s.say("a deploy with the old code as version 1 and the new one as version 2")
	if err := s.deploy(ctx, orderV1(s.bank, s.courier), orderV2(s.bank, s.courier, 2)); err != nil {
		return err
	}
	return s.cmds(ctx, []string{"resume", "--all", "--status", "changed", "--dry-run"}, []string{"resume", book}, []string{"changed"})
}

// pauseAndMove holds the flow back, and gives a run that did not begin to the
// new version.
func (s *shop) pauseAndMove(ctx context.Context) error {
	if err := s.cmd(ctx, "pause", "--flow", "order"); err != nil {
		return err
	}
	pen, err := s.buy(ctx, "order-3", 5)
	if err != nil {
		return err
	}
	return s.cmds(ctx, []string{"queues"}, []string{"versions"}, []string{"move", pen, "2"}, []string{"versions"}, []string{"pauses"}, []string{"unpause", "--flow", "order"}, []string{"queues"})
}

// limit lowers the cap of the orders that are open.
func (s *shop) limit(ctx context.Context) error {
	eng := s.eng
	// snippet:limit
	if err := eng.SetLimit(ctx, "open-orders", backend.MaxRuns(1)); err != nil {
		return err
	}
	// snippet:end
	if _, err := s.buy(ctx, "order-4", 7); err != nil {
		return err
	}
	if err := s.cmd(ctx, "queues"); err != nil {
		return err
	}
	s.say("back to the hundred of the code")
	if err := eng.SetLimit(ctx, "open-orders", backend.MaxRuns(100)); err != nil {
		return err
	}
	if err := s.idle(ctx); err != nil {
		return err
	}
	return s.cmd(ctx, "queues")
}

// cancel ends what still waits.
func (s *shop) cancel(ctx context.Context) error {
	return s.cmds(ctx, []string{"cancel", "--all", "--flow", "order", "--status", "waiting", "--dry-run"},
		[]string{"cancel", "--all", "--flow", "order", "--status", "waiting"}, []string{"queues"}, []string{"nodes"}, []string{"health"})
}

func main() {
	if err := run(context.Background(), os.Stdout); err != nil {
		log.Fatal(err)
	}
}
