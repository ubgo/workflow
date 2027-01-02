package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"os"
	"os/exec"
	"strings"
	"testing"
	"time"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/clock"
	"github.com/ubgo/workflow/cron"
	"github.com/ubgo/workflow/engine"
	"github.com/ubgo/workflow/filestore"
	"github.com/ubgo/workflow/memory"
	"github.com/ubgo/workflow/workflowtest"
)

// snippet:fakes
// desk stands in for the mail and payment services and remembers what they did.
type desk struct {
	did     []string
	refuses error
}

func (d *desk) mail() Service[Letter] {
	return Service[Letter]{"mail.send", func(_ context.Context, _ string, l Letter) (string, error) {
		d.did = append(d.did, "mail "+l.Template)
		return "sent", nil
	}}
}

func (d *desk) trial() workflow.Flow[Signup, string] {
	charge := Service[Bill]{"payments.charge", func(_ context.Context, _ string, b Bill) (string, error) {
		d.did = append(d.did, fmt.Sprint("charge ", b.Cents))
		return "ch_" + b.Signup, d.refuses
	}}
	return Trial(d.mail(), charge)
}

var alice = Signup{ID: "7", Email: "alice@example.com"}

// snippet:end

// snippet:inline
func TestTrialIsChargedAfterTwoWeeks(t *testing.T) {
	d := &desk{}
	start := time.Date(2026, 3, 1, 9, 0, 0, 0, time.UTC)
	fake := clock.NewFake(start)

	state, err := workflow.RunInline(t.Context(), d.trial(), alice, workflow.Clock(fake))
	if err != nil {
		t.Fatal(err)
	}
	if state != "active" || fmt.Sprint(d.did) != "[mail welcome charge 900]" {
		t.Fatalf("%s, %v", state, d.did)
	}
	if waited := fake.Now().Sub(start); waited != 14*24*time.Hour {
		t.Fatalf("charged after %s", waited)
	}
}

// snippet:end

// snippet:check
func TestTrial(t *testing.T) {
	check := func(name, want string, d *desk, opts ...workflowtest.CheckOption) {
		t.Run(name, func(t *testing.T) {
			state, err := workflowtest.Check(t, d.trial(), alice, append(opts, workflowtest.Errors(Codes))...)
			if err != nil || state != want {
				t.Fatalf("%s, %v, did %v", state, err, d.did)
			}
		})
	}
	check("nobody cancels", "active", &desk{})
	check("alice cancels", "cancelled", &desk{}, workflowtest.Answers(Cancel, "too expensive"))
	check("the card is declined", "declined", &desk{refuses: workflow.Permanent(ErrDeclined)})
}

// snippet:end

// snippet:save
var update = flag.Bool("update", false, "save a history of every path of the flow")

func TestSaveHistories(t *testing.T) {
	if !*update {
		t.Skip("run with -update for each release")
	}
	save := workflowtest.SaveHistory("testdata/histories")
	workflowtest.Check(t, (&desk{}).trial(), alice, workflowtest.Errors(Codes), save)
	workflowtest.Check(t, (&desk{}).trial(), alice, workflowtest.Errors(Codes), save, workflowtest.Answers(Cancel, "too expensive"))
}

// snippet:end

// snippet:requires
func TestTheHostHasWhatTheTrialNeeds(t *testing.T) {
	eng := engine.New(memory.New()) // make it as in production
	trial := (&desk{}).trial()
	nightly := workflow.Schedule(trial, "nightly", cron.Spec{Expr: "30 2 * * *"}, alice)
	workflowtest.Requires(t, eng.Features(), trial, nightly)
}

// snippet:end

// snippet:gate
func TestReplayGate(t *testing.T) {
	flows := []workflow.Definition{(&desk{}).trial()}
	workflowtest.ReplayDir(t, "testdata/histories", flows, workflowtest.Errors(Codes))
}

// snippet:end

// watch is the TB of a check that is meant to fail: it keeps what Check says.
type watch struct {
	*testing.T
	said []string
}

func (w *watch) Errorf(format string, args ...any) {
	w.said = append(w.said, fmt.Sprintf(format, args...))
}

func said(t *testing.T, file string, got []string) {
	t.Helper()
	b, err := os.ReadFile("testdata/" + file)
	if err != nil {
		t.Fatal(err)
	}
	for _, s := range got {
		if strings.Contains(s, strings.TrimSpace(string(b))) {
			return
		}
	}
	t.Fatalf("said:\n%s\nwant:\n%s", strings.Join(got, "\n"), b)
}

// The order of a map may come out the same eleven times in a row, so one Check
// can miss the mistake; the page says so.
func TestCheckFindsTheMapOrder(t *testing.T) {
	w := &watch{T: t}
	for range 50 {
		_, _ = workflowtest.Check(w, Remind((&desk{}).mail()), "monday")
	}
	said(t, "check.txt", w.said)
}

func TestGateFindsAChangedMail(t *testing.T) {
	changed := workflow.Define("trial", func(ctx workflow.Ctx, s Signup) (string, error) {
		_, err := workflow.Do(ctx, "mail", (&desk{}).mail(), Letter{s.Email, "hello"})
		return "", err
	}, workflow.Accepts(Cancel))
	w := &watch{T: t}
	workflowtest.ReplayDir(w, "testdata/histories", []workflow.Definition{changed}, workflowtest.Errors(Codes))
	said(t, "gate.txt", w.said)
}

func TestVetFindsTheMapOrder(t *testing.T) {
	const tool = "github.com/ubgo/workflow/workflowvet/cmd/workflowvet"
	if err := exec.Command("go", "list", tool).Run(); err != nil {
		t.Skip("workflowvet is not in this workspace")
	}
	b, err := exec.Command("go", "run", tool, ".").CombinedOutput()
	if err != nil {
		t.Fatalf("%v: %s", err, b)
	}
	said(t, "vet.txt", []string{string(b)})
}

func TestRun(t *testing.T) {
	var b strings.Builder
	if err := run(context.Background(), &b); err != nil {
		t.Fatal(err)
	}
	if want := "mail to alice@example.com: welcome\ncharge 900 cents for signup 7\n15 March: active\n"; b.String() != want {
		t.Fatalf("printed:\n%s", b.String())
	}
}

// snippet:killed
// The power fails while the card is charged. The next start must not send the
// welcome mail again, and must finish the charge.
func TestTrialSurvivesAKill(t *testing.T) {
	d, dir := &desk{}, t.TempDir()
	start := func(ctx context.Context, fl workflow.Flow[Signup, string]) (string, error) {
		return workflow.RunInline(ctx, fl, alice, workflow.Store(filestore.Dir(dir)), workflow.RunIDOf("trial-7"),
			workflow.Clock(clock.NewFake(time.Date(2026, 3, 1, 9, 0, 0, 0, time.UTC))))
	}

	ctx, cut := context.WithCancel(t.Context())
	dies := Service[Bill]{"payments.charge", func(ctx context.Context, _ string, _ Bill) (string, error) {
		cut()                // nobody will hear the answer of this call
		return "", ctx.Err() // so it returns no result
	}}
	if _, err := start(ctx, Trial(d.mail(), dies)); !errors.Is(err, context.Canceled) {
		t.Fatal(err)
	}

	state, err := start(t.Context(), d.trial())
	if err != nil || state != "active" || fmt.Sprint(d.did) != "[mail welcome charge 900]" {
		t.Fatalf("%s, %v, did %v", state, err, d.did)
	}
}

// snippet:end
