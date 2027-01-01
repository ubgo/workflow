// Command without-an-engine is a small tool that keeps its runs in a folder. A
// cron entry calls "wake", and every run whose time has come goes on. It is the
// code of docs/layers/without-an-engine.md.
package main

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log"
	"os"
	"path/filepath"
	"time"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/clock"
	"github.com/ubgo/workflow/codec"
	"github.com/ubgo/workflow/filestore"
	"github.com/ubgo/workflow/journal"
)

// snippet:flow
// Trial is a customer who tries the product.
type Trial struct {
	Name string `json:"name"`
}

// Remind writes on the first day, and again a week later.
func Remind(mail workflow.Action[string, string]) workflow.Flow[Trial, string] {
	return workflow.Define("trial.remind", func(ctx workflow.Ctx, t Trial) (string, error) {
		if _, err := workflow.Do(ctx, "welcome", mail, "welcome, "+t.Name); err != nil {
			return "", err
		}
		if err := workflow.Sleep(ctx, "week", 7*24*time.Hour); err != nil {
			return "", err
		}
		return workflow.Do(ctx, "ask", mail, t.Name+", do you like it?")
	})
}

// snippet:end

// Mail prints a letter in place of sending it.
type Mail struct{ w io.Writer }

func (Mail) Name() string { return "mail.send" }
func (Mail) Keyed() bool  { return true }

// Run implements workflow.Action.
func (m Mail) Run(ctx context.Context, text string) (string, error) {
	key, ok := workflow.CallKey(ctx)
	if !ok {
		return "", errors.New("mail.send: called outside a flow, so there is no key")
	}
	return m.post(key, text)
}

// post stands for the request to the mail server, which sends one letter for
// each key.
func (m Mail) post(_, text string) (string, error) {
	fmt.Fprintln(m.w, "  mail:", text)
	return "sent", nil
}

// tool is the program: a folder of runs, how they are written in it, and one flow.
type tool struct {
	out   io.Writer
	store *filestore.Store
	codec workflow.Codec
	flow  workflow.Flow[Trial, string]
	clk   clock.Clock
}

// snippet:start
// start begins the run of one customer. Asked twice, it goes on with the first.
func (t tool) start(ctx context.Context, c Trial) error {
	_, err := t.run(ctx, workflow.RunID("trial-"+c.Name), c)
	return err
}

func (t tool) run(ctx context.Context, id workflow.RunID, c Trial) (string, error) {
	out, err := workflow.RunInline(ctx, t.flow, c, workflow.Store(journal.WithCodec(t.store, t.codec)), workflow.RunIDOf(id), workflow.Clock(t.clk))
	if errors.Is(err, workflow.ErrWaiting) {
		return "", nil // it is saved, and goes on another day
	}
	return out, err
}

// snippet:end

// snippet:wake
// wake goes on with every run whose time has come.
func (t tool) wake(ctx context.Context) error {
	ids, err := t.store.Runs(ctx)
	var damaged *filestore.DamagedError
	if errors.As(err, &damaged) {
		fmt.Fprintln(t.out, "  cannot read:", damaged.Folders)
	} else if err != nil {
		return err
	}
	var errs []error
	for _, id := range ids {
		v, err := t.store.View(ctx, id)
		if err != nil {
			errs = append(errs, err)
			continue
		}
		if v.Flow != t.flow.Name() || v.Parent != nil || v.Status.Stopped() || v.DueAt.After(t.clk.Now()) {
			continue // a child goes on with its parent; the others are not ours, over, or not due
		}
		var c Trial
		whose := journal.CodecInfo{Run: v.Run, RunKey: v.Key, Flow: v.Flow, Labels: v.Labels, Payload: journal.PayloadInput}
		if err := t.codec.Unmarshal(ctx, whose, v.StartInput, &c); err != nil {
			errs = append(errs, err)
			continue
		}
		_, err = t.run(ctx, id, c)
		errs = append(errs, err)
	}
	return errors.Join(errs...)
}

// snippet:end

// snippet:list
func (t tool) list(ctx context.Context) error {
	ids, err := t.store.Runs(ctx)
	if damaged := (*filestore.DamagedError)(nil); err != nil && !errors.As(err, &damaged) {
		return err
	}
	errs := []error{err} // a run that cannot be read hides no other
	for _, id := range ids {
		v, err := t.store.View(ctx, id)
		if err != nil {
			errs = append(errs, err)
			continue
		}
		fmt.Fprintf(t.out, "  %s is %s", id, v.Status)
		if v.Status == workflow.StatusWaiting {
			fmt.Fprint(t.out, " until ", v.DueAt.Format(time.DateOnly))
		}
		fmt.Fprintln(t.out)
	}
	return errors.Join(errs...)
}

// snippet:end

// calendar is a clock that only the example moves: RunInline moves a
// clock.Fake forward by itself, in place of a wait.
type calendar struct{ clock.Clock }

func run(ctx context.Context, w io.Writer) error {
	dir, err := os.MkdirTemp("", "without-an-engine")
	if err != nil {
		return err
	}
	defer os.RemoveAll(dir)
	day := clock.NewFake(time.Date(2027, 3, 1, 9, 0, 0, 0, time.UTC))
	t := tool{out: w, store: filestore.Dir(filepath.Join(dir, "runs")), codec: codec.JSON(), flow: Remind(Mail{w}), clk: calendar{day}}
	say := func(what string) { fmt.Fprintf(w, "%s: %s\n", day.Now().Format(time.DateOnly), what) }

	say("start alice")
	if err := t.start(ctx, Trial{Name: "alice"}); err != nil {
		return err
	}
	day.Advance(2 * 24 * time.Hour)
	say("start bob")
	if err := t.start(ctx, Trial{Name: "bob"}); err != nil {
		return err
	}
	for range 2 {
		day.Advance(5 * 24 * time.Hour)
		say("wake, then list")
		if err := errors.Join(t.wake(ctx), t.list(ctx)); err != nil {
			return err
		}
	}
	return nil
}

func main() {
	if err := run(context.Background(), os.Stdout); err != nil {
		log.Fatal(err)
	}
}
