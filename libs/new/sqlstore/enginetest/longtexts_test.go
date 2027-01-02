package enginetest_test

import (
	"context"
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/cron"
	"github.com/ubgo/workflow/engine"
	"github.com/ubgo/workflow/engine/backend"
	"github.com/ubgo/workflow/journal"
	"github.com/ubgo/workflow/sqlstore"
	"github.com/ubgo/workflow/sqlstore/enginetest"
	"github.com/ubgo/workflow/undo"
)

// paid is a charge that can be given back; it counts both.
type paid struct{ took, gave *int }

func (paid) Name() string  { return "card.charge" }
func (paid) Keyed() bool   { return true }
func (paid) CanUndo() bool { return true }

func (p paid) Run(ctx context.Context, cents int) (string, error) {
	workflow.CallKey(ctx)
	*p.took++
	return "receipt", nil
}

func (p paid) Undo(ctx context.Context, cents int, receipt string) error {
	workflow.CallKey(ctx)
	*p.gave++
	return nil
}

// payUnderName charges in an inline run of that id, which also calls a child.
func payUnderName(ctx context.Context, st journal.InlineStore, id string, p paid) error {
	child := workflow.Define("receipt", func(ctx workflow.Ctx, in string) (string, error) {
		return workflow.Run(ctx, "show", func(context.Context) (string, error) { return in, nil }, workflow.ReadOnly()) // nothing to undo
	})
	order := workflow.Define("order", func(ctx workflow.Ctx, cents int) (string, error) {
		receipt, err := workflow.Do(ctx, "charge", p, cents)
		if err != nil {
			return "", err
		}
		return workflow.Call(ctx, "print", child, receipt)
	})
	_, err := workflow.RunInline(ctx, order, 900, workflow.Store(st), workflow.RunIDOf(workflow.RunID(id)))
	return err
}

// TestARunOfAnyNameIsKeptAndUndone: RunIDOf takes 1 to 255 bytes. Every store keeps such
// a run, its child and its undo run, whose own id is longer: what was charged can be
// given back.
func TestARunOfAnyNameIsKeptAndUndone(t *testing.T) {
	try := func(t *testing.T, st journal.InlineStore) {
		for _, n := range []int{42, 43, 47, 64, 65, 233, 234, 255} { // around 64, and where the undo run's id is the longest
			var took, gave int
			p := paid{&took, &gave}
			id := strings.Repeat("a", n)
			if err := payUnderName(t.Context(), st, id, p); err != nil || took != 1 {
				t.Errorf("an id of %d bytes: %d charges, %v", n, took, err)
				continue
			}
			act, _ := undo.Undoable[int, string](p)
			if _, err := undo.Run(t.Context(), st, workflow.RunID(id), []undo.Action{act}); err != nil || gave != 1 {
				t.Errorf("the charge of the run with an id of %d bytes was given back %d times, %v; want once", n, gave, err)
			}
		}
	}
	t.Run("memory", func(t *testing.T) { try(t, journal.NewMemoryJournal()) })
	enginetest.Each(t, func(t *testing.T, e enginetest.Engine) { try(t, e.Open(t, e.Loc(t))) })
}

// sameTextAs are the columns that hold a text this test puts into another column, by the
// name of that one.
var sameTextAs = map[string]string{
	"runs.holder":        "flow_nodes.node", // cleared when the run ends
	"runs.made_by":       "runs.id",         // only an engine's run is made by a call, and its id has 34 characters
	"run_labels.run":     "runs.id",
	"run_limits.run":     "runs.id",
	"groups.parent":      "runs.id",
	"group_parts.parent": "runs.id",
	"group_ends.parent":  "runs.id",
	"gone.run":           "runs.id",
	"schedules.last_run": "runs.id",
}

// TestTheLongestTextsAreKept: the longest text that the library lets an app give for each
// name fits its column on every engine. On Postgres it asks the catalogue for every
// column with a limit above that of a hash, so a new one has to be filled here too.
func TestTheLongestTextsAreKept(t *testing.T) {
	name, key := strings.Repeat("n", 128), strings.Repeat("k", 255)
	enginetest.Each(t, func(t *testing.T, e enginetest.Engine) {
		ctx, cancel := context.WithTimeout(t.Context(), time.Minute)
		defer cancel()
		loc := e.Loc(t)
		s := e.Open(t, loc)
		var took, gave int
		p := paid{&took, &gave}
		if err := payUnderName(ctx, s, key, p); err != nil {
			t.Error(err)
		}
		act, _ := undo.Undoable[int, string](p)
		if _, err := undo.Run(ctx, s, workflow.RunID(key), []undo.Action{act}); err != nil {
			t.Error(err)
		}

		long := strings.Repeat("l", 5000)
		fl := workflow.Define(name, func(_ workflow.Ctx, in string) (string, error) { return in, nil }).
			LimitBy(1, func(string) string { return long })
		eng := engine.New(s.Backend(), engine.Poll(20*time.Millisecond), engine.Node(name))
		eng.Worker() // the one below is "<name>/2"
		w := eng.Worker()
		if err := w.Register(fl); err != nil {
			t.Fatal(err)
		}
		if err := w.Schedule(workflow.Schedule(fl, name, cron.Spec{Expr: "0 0 1 1 *"}, "tick")); err != nil {
			t.Fatal(err)
		}
		runWorker(t, ctx, w)
		h, err := fl.Start(ctx, eng, "x", workflow.Key(key), workflow.Queue(name),
			workflow.Labels(map[string]string{name: strings.Repeat("v", 1000)}))
		if err != nil {
			t.Fatal(err)
		}
		if _, err := h.Result(ctx); err != nil {
			t.Fatal(err)
		}
		if err := eng.SetLimit(ctx, long, backend.MaxRuns(2)); err != nil {
			t.Error(err)
		}
		for _, target := range []backend.PauseTarget{{Queue: name}, {Flow: name}} {
			if err := eng.Pause(ctx, target); err != nil {
				t.Error(err)
			}
		}
		if e.Name == "postgres" {
			everyColumnHasItsLongest(t, ctx, s, loc)
		}
	})
}

// everyColumnHasItsLongest: each text column wider than a hash holds a text of the
// longest kind it is for: 255 in one for a run's id or key, else 128.
func everyColumnHasItsLongest(t *testing.T, ctx context.Context, s *sqlstore.Store, prefix string) {
	t.Helper()
	rows, err := s.DB().QueryContext(ctx, `SELECT table_name, column_name, character_maximum_length FROM information_schema.columns
	WHERE table_schema = current_schema() AND starts_with(table_name, $1) AND table_name <> $2
		AND character_maximum_length > 64 ORDER BY 1, 2`, prefix, prefix+"migrations")
	if err != nil {
		t.Fatal(err)
	}
	type column struct {
		table, name string
		width       int
	}
	var cols []column
	for rows.Next() {
		var c column
		if err := rows.Scan(&c.table, &c.name, &c.width); err != nil {
			t.Fatal(err)
		}
		cols = append(cols, c)
	}
	if err := rows.Err(); err != nil {
		t.Fatal(err)
	}
	if len(cols) < len(sameTextAs) {
		t.Fatalf("the catalogue names %d columns, fewer than are listed here", len(cols))
	}
	for _, c := range cols {
		at := strings.TrimPrefix(c.table, prefix) + "." + c.name
		if sameTextAs[at] != "" {
			continue
		}
		want := 128
		if c.width == 255 {
			want = 255
		}
		var got int
		if err := s.DB().QueryRowContext(ctx, fmt.Sprintf("SELECT COALESCE(MAX(LENGTH(%s)), 0) FROM %s", c.name, c.table)).Scan(&got); err != nil {
			t.Fatal(err)
		}
		if got < want {
			t.Errorf("%s takes %d characters, and the longest text in it has %d: fill it with one of %d here", at, c.width, got, want)
		}
	}
}

// TestMigrateWidensTheRunIDs (Postgres): in tables whose columns take 64 characters of a
// run's id, as they did before, Migrate makes room for 255 and keeps the runs.
func TestMigrateWidensTheRunIDs(t *testing.T) {
	e := enginetest.PostgresOnly(t)
	loc := e.Loc(t)
	s := e.Open(t, loc)
	var took, gave int
	p := paid{&took, &gave}
	if err := payUnderName(t.Context(), s, "order-1", p); err != nil {
		t.Fatal(err)
	}
	for table, cols := range map[string][]string{"runs": {"id", "parent", "made_by", "undo_of"}, "records": {"run"}, "run_labels": {"run"},
		"run_limits": {"run"}, "groups": {"parent"}, "group_parts": {"parent"}, "group_ends": {"parent"}, "gone": {"run"}, "schedules": {"last_run"}} {
		for _, c := range cols {
			if _, err := s.DB().ExecContext(t.Context(), fmt.Sprintf("ALTER TABLE %s ALTER COLUMN %s TYPE VARCHAR(64)", loc+table, c)); err != nil {
				t.Fatal(err)
			}
		}
	}
	long := strings.Repeat("a", 255)
	if err := payUnderName(t.Context(), s, long, p); err == nil {
		t.Fatal("the setting: the narrow tables took the long id")
	}
	if err := s.Migrate(t.Context()); err != nil {
		t.Fatal(err)
	}
	if err := payUnderName(t.Context(), s, long, p); err != nil {
		t.Errorf("after Migrate: %v", err)
	}
	var narrow int
	if err := s.DB().QueryRowContext(t.Context(), `SELECT COUNT(*) FROM information_schema.columns WHERE table_schema = current_schema()
		AND starts_with(table_name, $1) AND column_name IN ('run', 'parent', 'made_by', 'undo_of', 'last_run') AND character_maximum_length < 255`, loc).Scan(&narrow); err != nil || narrow != 0 {
		t.Errorf("%d columns for a run's id are still narrow, %v", narrow, err)
	}
	if v, err := s.View(t.Context(), "order-1"); err != nil || v.Status != journal.RunDone {
		t.Errorf("the run from before: %v, %v", v.Status, err)
	}
}
