package enginetest

import (
	"context"
	"database/sql"
	"fmt"
	"sort"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/sqlstore"
)

// versionLog records which client ran which step of which run version.
type versionLog struct {
	mu  sync.Mutex
	ran []string // "<client> <step> v<version>"
}

func (l *versionLog) add(s string) {
	l.mu.Lock()
	l.ran = append(l.ran, s)
	l.mu.Unlock()
}

func (l *versionLog) all() []string {
	l.mu.Lock()
	defer l.mu.Unlock()
	return append([]string(nil), l.ran...)
}

// versioned is one definition of workflow "w": step a, a 50 ms sleep, then
// step b, each logging who ran it.
func versioned(who string, version, min int, log *versionLog) workflow.Workflow {
	step := func(name string) workflow.Handler {
		return func(ctx context.Context, in []byte) ([]byte, error) {
			info, _ := workflow.StepInfoFrom(ctx)
			log.add(fmt.Sprintf("%s %s v%d", who, name, info.Version))
			return in, nil
		}
	}
	return workflow.Workflow{Name: "w", Version: version, MinVersion: min, Steps: []workflow.Step{
		{Name: "a", Run: step("a")},
		{Name: "nap", After: []string{"a"}, Sleep: 50 * time.Millisecond},
		{Name: "b", After: []string{"nap"}, Run: step("b")},
	}}
}

func startVersioned(t *testing.T, e engine, db *sql.DB, prefix string, wf workflow.Workflow, opts ...sqlstore.Option) *sqlstore.Client {
	t.Helper()
	c := newClient(t, e, db, prefix, opts...)
	if err := c.Register(wf); err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	t.Cleanup(cancel)
	if err := c.Start(ctx); err != nil {
		t.Fatal(err)
	}
	return c
}

// TestWorkflowVersions (LO-11): while an old worker (v1) and a new one
// (v2) share the database, a run enqueued by v2 code is never admitted,
// run or advanced by the v1 worker, and waits until a v2 worker runs it;
// a v2 worker with MinVersion 0 drains a v1 run; a pinned worker
// (MinVersion 2) leaves the v1 run alone. RunInfo and StepInfo report the
// run's version.
func TestWorkflowVersions(t *testing.T) {
	for _, e := range engines(t) {
		t.Run(e.name, func(t *testing.T) {
			ctx := context.Background()
			db, prefix := e.open(t)
			log := &versionLog{}
			old := startVersioned(t, e, db, prefix, versioned("old", 1, 0, log))
			web := startVersioned(t, e, db, prefix, versioned("web", 2, 0, log), sqlstore.WithEnqueueOnly())
			ref2, err := web.Enqueue(ctx, workflow.Job{Workflow: "w", Payload: []byte(`"v2"`)})
			if err != nil {
				t.Fatal(err)
			}
			ref1, err := old.Enqueue(ctx, workflow.Job{Workflow: "w", Payload: []byte(`"v1"`)})
			if err != nil {
				t.Fatal(err)
			}
			waitStatus(t, old, ref1, workflow.StatusSucceeded)
			time.Sleep(10 * testPoll)
			if st, _ := old.Status(ctx, ref2); st != workflow.StatusQueued {
				t.Fatalf("v2 run on a v1-only fleet is %v; want queued (waiting for a v2 worker)", st)
			}
			if info := runInfo(t, old, ref2); info.Version != 2 {
				t.Fatalf("RunInfo.Version = %d; want 2", info.Version)
			}
			if info := runInfo(t, old, ref1); info.Version != 1 {
				t.Fatalf("RunInfo.Version of the v1 run = %d; want 1", info.Version)
			}

			// A pinned v2 worker runs the v2 run; a v1 run enqueued now
			// waits for a worker that runs version 1.
			pinned := startVersioned(t, e, db, prefix, versioned("pinned", 2, 2, log))
			waitStatus(t, pinned, ref2, workflow.StatusSucceeded)
			old.Stop()
			ref1b, err := web.Enqueue(ctx, workflow.Job{Workflow: "w"}) // v2
			if err != nil {
				t.Fatal(err)
			}
			waitStatus(t, pinned, ref1b, workflow.StatusSucceeded)

			// With only v2 workers left, a v1 run (written by a v1 client
			// that does not run work) waits for the draining worker.
			oldWeb := startVersioned(t, e, db, prefix, versioned("oldweb", 1, 0, log), sqlstore.WithEnqueueOnly())
			ref1c, err := oldWeb.Enqueue(ctx, workflow.Job{Workflow: "w"})
			if err != nil {
				t.Fatal(err)
			}
			time.Sleep(10 * testPoll)
			if st, _ := pinned.Status(ctx, ref1c); st != workflow.StatusQueued {
				t.Fatalf("v1 run with only a pinned v2 worker is %v; want queued", st)
			}
			drain := startVersioned(t, e, db, prefix, versioned("drain", 2, 0, log))
			waitStatus(t, drain, ref1c, workflow.StatusSucceeded)

			for _, line := range log.all() {
				var who, step string
				var v int
				if _, err := fmt.Sscanf(line, "%s %s v%d", &who, &step, &v); err != nil {
					t.Fatal(line, err)
				}
				switch {
				case who == "old" && v != 1, who == "pinned" && v != 2, who == "drain" && v > 2:
					t.Errorf("%s: a worker ran a run of a version it does not run", line)
				}
			}
		})
	}
}

// TestWorkflowVersionSleepNotAdvancedByOldCode: a v2 run asleep between
// its steps is not woken by a v1 worker (which would apply its own step
// graph); it finishes once a v2 worker is back.
func TestWorkflowVersionSleepNotAdvancedByOldCode(t *testing.T) {
	for _, e := range engines(t) {
		t.Run(e.name, func(t *testing.T) {
			ctx := context.Background()
			db, prefix := e.open(t)
			log := &versionLog{}
			v2 := startVersioned(t, e, db, prefix, versioned("new", 2, 0, log))
			ref, err := v2.Enqueue(ctx, workflow.Job{Workflow: "w"})
			if err != nil {
				t.Fatal(err)
			}
			waitFor(t, 10*time.Second, "the v2 run asleep after step a", func() bool {
				st, _ := v2.Status(ctx, ref)
				return st == workflow.StatusWaiting
			})
			v2.Stop()
			old := startVersioned(t, e, db, prefix, versioned("old", 1, 0, log))
			time.Sleep(200*time.Millisecond + 10*testPoll)
			if st, _ := old.Status(ctx, ref); st.IsTerminal() {
				t.Fatalf("the v1 worker advanced the sleeping v2 run to %v", st)
			}
			var nap string
			q := "SELECT status FROM " + e.dialect.QuoteIdent(prefix+"steps") + " WHERE run_id = " + e.dialect.Placeholder(1) + " AND name = 'nap'"
			if err := db.QueryRowContext(ctx, q, string(ref.RunID)).Scan(&nap); err != nil {
				t.Fatal(err)
			}
			if nap != "sleeping" {
				t.Fatalf("the v2 run's sleep is %q after the v1 worker ran past its end; want sleeping (only a v2 worker wakes it)", nap)
			}
			again := startVersioned(t, e, db, prefix, versioned("new2", 2, 0, log))
			waitStatus(t, again, ref, workflow.StatusSucceeded)
			if got := log.all(); len(got) != 2 || got[1] != "new2 b v2" {
				t.Fatalf("log = %v; want step a by new and step b by new2, both v2", got)
			}
		})
	}
}

// shaped is one definition of workflow "w" with the given steps, each
// "name" or "name<parent" (one parent), every Run step logging
// "<who> <step> v<run version>". A step named in hold blocks until its
// client stops, so the test can replace a worker in the middle of a run.
//
// The workflow has a concurrency policy so that a run is admitted by a
// dispatcher's pass, never inline by the client that enqueues it (as
// Postgres and MySQL do for a workflow without one): the tests choose
// which definition admits a run.
func shaped(who string, version int, log *versionLog, hold string, steps ...string) workflow.Workflow {
	wf := workflow.Workflow{Name: "w", Version: version, Concurrency: &workflow.Concurrency{MaxRuns: 100}}
	for _, s := range steps {
		name, parent, _ := strings.Cut(s, "<")
		st := workflow.Step{Name: name, Run: func(ctx context.Context, in []byte) ([]byte, error) {
			if name == hold {
				<-ctx.Done()
				return nil, ctx.Err()
			}
			info, _ := workflow.StepInfoFrom(ctx)
			log.add(fmt.Sprintf("%s %s v%d", who, name, info.Version))
			return in, nil
		}}
		if parent != "" {
			st.After = []string{parent}
		}
		wf.Steps = append(wf.Steps, st)
	}
	return wf
}

// stepRows waits until run ref has step rows (it was admitted) and
// returns their names and statuses, "name=status" sorted.
func stepRows(t *testing.T, e engine, db *sql.DB, prefix string, ref workflow.RunRef) []string {
	t.Helper()
	q := "SELECT name, status FROM " + e.dialect.QuoteIdent(prefix+"steps") + " WHERE run_id = " + e.dialect.Placeholder(1) + " ORDER BY name"
	var out []string
	waitFor(t, 10*time.Second, "the run's step rows", func() bool {
		out = out[:0]
		rows, err := db.QueryContext(context.Background(), q, string(ref.RunID))
		if err != nil {
			t.Fatal(err)
		}
		defer rows.Close()
		for rows.Next() {
			var n, s string
			if err := rows.Scan(&n, &s); err != nil {
				t.Fatal(err)
			}
			out = append(out, n+"="+s)
		}
		return len(out) > 0
	})
	return out
}

// sortedLog is log's lines sorted (steps of one run may interleave).
func sortedLog(log *versionLog) []string {
	got := log.all()
	sort.Strings(got)
	return got
}

// TestWorkflowVersionAdmittedByOlderMoreSteps: a run admitted by a v1
// client (its step rows charge and email) and finished by a v2 worker that
// added a fraud step before the charge succeeds, with the v2 steps run
// for it: the newer definition drains the run with its own steps, as it
// does when it admits the run itself. The run used to stay active with
// nothing to claim, because the run was judged done when its succeeded
// steps numbered the executing definition's three.
func TestWorkflowVersionAdmittedByOlderMoreSteps(t *testing.T) {
	for _, e := range engines(t) {
		t.Run(e.name, func(t *testing.T) {
			ctx := context.Background()
			db, prefix := e.open(t)
			log := &versionLog{}
			sched := startVersioned(t, e, db, prefix, shaped("old", 1, log, "", "charge", "email<charge"), sqlstore.WithSchedulerOnly())
			ref, err := sched.Enqueue(ctx, workflow.Job{Workflow: "w"})
			if err != nil {
				t.Fatal(err)
			}
			if got := stepRows(t, e, db, prefix, ref); strings.Join(got, " ") != "charge=ready email=pending" {
				t.Fatalf("the v1 admission wrote %v; want the v1 steps", got)
			}
			sched.Stop()
			newer := startVersioned(t, e, db, prefix, shaped("new", 2, log, "", "fraud", "charge<fraud", "email<charge"))
			waitStatus(t, newer, ref, workflow.StatusSucceeded)
			if got, want := strings.Join(sortedLog(log), ", "), "new charge v1, new email v1, new fraud v1"; got != want {
				t.Fatalf("ran %s; want %s", got, want)
			}
		})
	}
}

// TestWorkflowVersionAdmittedByOlderFewerSteps: v1 (a, b, then c after a)
// ran b and was replaced while running a; v2 (a, then d after a) dropped
// b and c and added d. The v2 worker finishes the run with its own steps:
// d runs and c does not. The run used to succeed as soon as a finished,
// without d, because the succeeded steps (a, and b of v1) numbered v2's
// two.
func TestWorkflowVersionAdmittedByOlderFewerSteps(t *testing.T) {
	for _, e := range engines(t) {
		t.Run(e.name, func(t *testing.T) {
			ctx := context.Background()
			db, prefix := e.open(t)
			log := &versionLog{}
			old := startVersioned(t, e, db, prefix, shaped("old", 1, log, "a", "a", "b", "c<a"))
			ref, err := old.Enqueue(ctx, workflow.Job{Workflow: "w"})
			if err != nil {
				t.Fatal(err)
			}
			waitFor(t, 10*time.Second, "v1 to run b", func() bool { return len(log.all()) == 1 })
			waitFor(t, 10*time.Second, "v1 to hold a", func() bool {
				return strings.Join(stepRows(t, e, db, prefix, ref), " ") == "a=running b=succeeded c=pending"
			})
			old.Stop() // hands a back
			newer := startVersioned(t, e, db, prefix, shaped("new", 2, log, "", "a", "d<a"))
			waitStatus(t, newer, ref, workflow.StatusSucceeded)
			if got, want := strings.Join(sortedLog(log), ", "), "new a v1, new d v1, old b v1"; got != want {
				t.Fatalf("ran %s; want %s", got, want)
			}
		})
	}
}

// TestWorkflowVersionDroppedStepInFlight: v1 (a, b after a, c after b)
// was replaced while running b; v2 (a, then c after a) has no b. The v2
// worker does not fail the run for a step it has no handler for: it
// drops b (its row is marked cancelled) and runs c.
func TestWorkflowVersionDroppedStepInFlight(t *testing.T) {
	for _, e := range engines(t) {
		t.Run(e.name, func(t *testing.T) {
			ctx := context.Background()
			db, prefix := e.open(t)
			log := &versionLog{}
			old := startVersioned(t, e, db, prefix, shaped("old", 1, log, "b", "a", "b<a", "c<b"))
			ref, err := old.Enqueue(ctx, workflow.Job{Workflow: "w"})
			if err != nil {
				t.Fatal(err)
			}
			waitFor(t, 10*time.Second, "v1 to hold b", func() bool {
				return strings.Join(stepRows(t, e, db, prefix, ref), " ") == "a=succeeded b=running c=pending"
			})
			old.Stop() // hands b back
			newer := startVersioned(t, e, db, prefix, shaped("new", 2, log, "", "a", "c<a"))
			waitStatus(t, newer, ref, workflow.StatusSucceeded)
			if got, want := strings.Join(sortedLog(log), ", "), "new c v1, old a v1"; got != want {
				t.Fatalf("ran %s; want %s", got, want)
			}
			if got := strings.Join(stepRows(t, e, db, prefix, ref), " "); got != "a=succeeded b=cancelled c=succeeded" {
				t.Fatalf("step rows %s; want a and c succeeded, b dropped (cancelled)", got)
			}
		})
	}
}

// TestWorkflowVersionOldWorkerLeavesNewSteps: during a rolling deploy a
// v2 node admits a v1 run, so the run's steps are v2's (fraud first). A
// v1 worker still running claims only the steps its definition has: it
// leaves fraud alone instead of failing the run for want of a handler,
// and the run finishes once a v2 worker runs fraud.
func TestWorkflowVersionOldWorkerLeavesNewSteps(t *testing.T) {
	for _, e := range engines(t) {
		t.Run(e.name, func(t *testing.T) {
			ctx := context.Background()
			db, prefix := e.open(t)
			log := &versionLog{}
			oldWeb := startVersioned(t, e, db, prefix, shaped("oldweb", 1, log, "", "charge", "email<charge"), sqlstore.WithEnqueueOnly())
			ref, err := oldWeb.Enqueue(ctx, workflow.Job{Workflow: "w"})
			if err != nil {
				t.Fatal(err)
			}
			v2 := shaped("new", 2, log, "", "fraud", "charge<fraud", "email<charge")
			sched := startVersioned(t, e, db, prefix, v2, sqlstore.WithSchedulerOnly())
			if got := stepRows(t, e, db, prefix, ref); strings.Join(got, " ") != "charge=pending email=pending fraud=ready" {
				t.Fatalf("the v2 admission wrote %v; want the v2 steps", got)
			}
			sched.Stop()
			startVersioned(t, e, db, prefix, shaped("old", 1, log, "", "charge", "email<charge"))
			time.Sleep(20 * testPoll)
			if st, _ := oldWeb.Status(ctx, ref); st.IsTerminal() {
				t.Fatalf("with only a v1 worker, the run whose steps are v2's ended %v; want it waiting for a v2 worker", st)
			}
			newer := startVersioned(t, e, db, prefix, v2)
			waitStatus(t, newer, ref, workflow.StatusSucceeded)
			for _, line := range log.all() {
				if strings.HasPrefix(line, "old fraud") {
					t.Fatalf("the v1 worker ran %s", line)
				}
			}
		})
	}
}

// TestWorkflowVersionRunOlderThanTwoDefinitions: an unversioned run (from
// a web node that does not register the workflow) is admitted by a v2
// node, so its steps are v2's (fraud first), and only a v1 worker is left.
// Both definitions are newer than the run, so the v1 worker drains it
// with its own steps: it drops fraud, which v1 does not have, and runs the
// rest. A v2 worker started afterwards does not add fraud back.
func TestWorkflowVersionRunOlderThanTwoDefinitions(t *testing.T) {
	for _, e := range engines(t) {
		t.Run(e.name, func(t *testing.T) {
			ctx := context.Background()
			db, prefix := e.open(t)
			log := &versionLog{}
			web := newClient(t, e, db, prefix, sqlstore.WithEnqueueOnly())
			if err := web.Start(ctx); err != nil {
				t.Fatal(err)
			}
			ref, err := web.Enqueue(ctx, workflow.Job{Workflow: "w"})
			if err != nil {
				t.Fatal(err)
			}
			v2 := shaped("new", 2, log, "", "fraud", "charge<fraud", "email<charge")
			sched := startVersioned(t, e, db, prefix, v2, sqlstore.WithSchedulerOnly())
			if got := stepRows(t, e, db, prefix, ref); strings.Join(got, " ") != "charge=pending email=pending fraud=ready" {
				t.Fatalf("the v2 admission wrote %v; want the v2 steps", got)
			}
			sched.Stop()
			old := startVersioned(t, e, db, prefix, shaped("old", 1, log, "", "charge", "email<charge"))
			waitStatus(t, old, ref, workflow.StatusSucceeded)
			if got, want := strings.Join(sortedLog(log), ", "), "old charge v0, old email v0"; got != want {
				t.Fatalf("ran %s; want %s", got, want)
			}
			if got := strings.Join(stepRows(t, e, db, prefix, ref), " "); got != "charge=succeeded email=succeeded fraud=cancelled" {
				t.Fatalf("step rows %s; want fraud dropped by the v1 worker", got)
			}
		})
	}
}

// TestWorkflowVersionTwoDefinitionsDoNotUndoEachOther: v1 (legacy, then
// charge) and v2 (fraud, then charge) both run an unversioned run, which
// neither admitted the way the other would: each drops the step it does
// not have, and neither adds back a step the other dropped, so the run
// ends instead of passing from one definition to the other forever.
func TestWorkflowVersionTwoDefinitionsDoNotUndoEachOther(t *testing.T) {
	for _, e := range engines(t) {
		t.Run(e.name, func(t *testing.T) {
			ctx := context.Background()
			db, prefix := e.open(t)
			log := &versionLog{}
			web := newClient(t, e, db, prefix, sqlstore.WithEnqueueOnly())
			if err := web.Start(ctx); err != nil {
				t.Fatal(err)
			}
			var refs []workflow.RunRef
			for range 20 {
				ref, err := web.Enqueue(ctx, workflow.Job{Workflow: "w"})
				if err != nil {
					t.Fatal(err)
				}
				refs = append(refs, ref)
			}
			startVersioned(t, e, db, prefix, shaped("old", 1, log, "", "legacy", "charge<legacy"))
			startVersioned(t, e, db, prefix, shaped("new", 2, log, "", "fraud", "charge<fraud"))
			for _, ref := range refs {
				waitStatus(t, web, ref, workflow.StatusSucceeded)
			}
			for _, ref := range refs {
				charge := 0
				for _, r := range stepRows(t, e, db, prefix, ref) {
					if r == "charge=succeeded" {
						charge++
					}
				}
				if charge != 1 {
					t.Fatalf("run %s: step rows %v; want charge succeeded once", ref.RunID, stepRows(t, e, db, prefix, ref))
				}
			}
		})
	}
}
