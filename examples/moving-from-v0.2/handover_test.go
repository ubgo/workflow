package main

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"path/filepath"
	"testing"
	"time"

	"github.com/ubgo/sqlb/sqlite"
	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/engine"
	"github.com/ubgo/workflow/engine/backend"
	"github.com/ubgo/workflow/sqlstore"
)

// snippet:rest
type refundIn struct {
	ID       string    `json:"id"`
	DecideBy time.Time `json:"decide_by,omitzero"` // set when v0.2 already waited for a part of the three days
}

func patience(ctx workflow.Ctx, in refundIn) (time.Duration, error) {
	if in.DecideBy.IsZero() {
		return 72 * time.Hour, nil
	}
	now, err := workflow.Run(ctx, "now", func(context.Context) (time.Time, error) { return time.Now(), nil }, workflow.ReadOnly())
	return max(in.DecideBy.Sub(now), time.Second), err // a Timeout of 0 would wait for ever
}

// snippet:end

func handoverFlows() (remind workflow.Flow[string, string], refund workflow.Flow[refundIn, string]) {
	remind = workflow.Define("remind", func(_ workflow.Ctx, who string) (string, error) { return "mail to " + who, nil })
	refund = workflow.Define("refund", func(ctx workflow.Ctx, in refundIn) (string, error) {
		limit, err := patience(ctx, in)
		if err != nil {
			return "", err
		}
		d, err := workflow.Wait(ctx, "approval", Decided, workflow.Timeout(limit))
		if err != nil {
			return "", err
		}
		return fmt.Sprintf("%s paid, said %s", in.ID, d.By), nil
	}, workflow.Accepts(Decided))
	return remind, refund
}

// snippet:take
// takeOver starts what v0.2 gave away. The note is taken and the run is
// started in one transaction, so each is started once, however many new
// workers call this.
func takeOver(ctx context.Context, db *sql.DB, eng *engine.Engine, remind workflow.Flow[string, string], refund workflow.Flow[refundIn, string]) (int, error) {
	tx, err := db.BeginTx(ctx, nil)
	if err != nil {
		return 0, err
	}
	defer tx.Rollback()
	notes, err := take(ctx, tx)
	if err != nil {
		return 0, err
	}
	for _, n := range notes {
		var who string // both old inputs are one string
		if err := json.Unmarshal(n.input, &who); err != nil {
			return 0, err
		}
		switch n.flow {
		case "remind":
			_, err = remind.Start(ctx, eng.Tx(tx), who, workflow.At(n.due))
		case "refund":
			_, err = refund.Start(ctx, eng.Tx(tx), refundIn{ID: who, DecideBy: n.due}, workflow.Key(who), workflow.KeepKey())
		default:
			err = fmt.Errorf("a note of the unknown flow %q", n.flow)
		}
		if err != nil {
			return 0, err
		}
	}
	if err := tx.Commit(); err != nil {
		return 0, err
	}
	eng.Wake()
	return len(notes), nil
}

type note struct {
	flow  string
	input []byte
	due   time.Time
}

func take(ctx context.Context, tx *sql.Tx) ([]note, error) {
	rows, err := tx.QueryContext(ctx, `UPDATE handovers SET state = 'taken' WHERE state = 'ready' RETURNING flow, input, due`)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var all []note
	for rows.Next() {
		var n note
		var input string
		var due int64
		if err := rows.Scan(&n.flow, &input, &due); err != nil {
			return nil, err
		}
		n.input, n.due = []byte(input), time.Unix(due, 0).UTC()
		all = append(all, n)
	}
	return all, rows.Err()
}

// snippet:end

// The work that waits for days goes to v0.3 with the time it has left: given
// away, taken back, given away again, and taken over once.
func TestHandover(t *testing.T) {
	ctx, dir := t.Context(), t.TempDir()
	path := filepath.Join(dir, "shop.db")
	old := oldShop(t, dir, "v02handover")
	db, err := sql.Open("sqlite", path+"?_pragma=busy_timeout(10000)&_pragma=journal_mode(WAL)&_txlock=immediate")
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	states := func() string {
		t.Helper()
		var s string
		if err := db.QueryRowContext(ctx, `SELECT coalesce(group_concat(x, ' '), '') FROM
			(SELECT flow || ':' || state || ':' || count(*) AS x FROM handovers GROUP BY flow, state ORDER BY flow, state)`).Scan(&s); err != nil {
			t.Fatal(err)
		}
		return s
	}

	begun := time.Now()
	old("shop", path)
	if out := old("handover", path); out != "remind \"alice\"\n" {
		t.Fatalf("the old worker printed %q, want the reminder that was due", out)
	}
	if runs, err := left(ctx, db); err != nil || len(runs) > 0 {
		t.Fatalf("after the hand-over: %v, %v", runs, err)
	}
	if got := states(); got != "refund:ready:1 remind:ready:1" {
		t.Fatalf("the notes: %s", got)
	}
	// The hand-over died after it cancelled the refund and before it looked again.
	if _, err := db.ExecContext(ctx, `UPDATE handovers SET state = 'asked' WHERE flow = 'refund'`); err != nil {
		t.Fatal(err)
	}
	old("back", path) // called off: v0.2 has its work again
	if got := states(); got != "refund:back:1 remind:back:1" {
		t.Fatalf("the notes after the way back: %s", got)
	}
	if runs, err := left(ctx, db); err != nil || runs["scheduled"] != 1 || runs["scheduled"]+runs["pending"]+runs["active"] != 2 {
		t.Fatalf("after the way back: %v, %v", runs, err)
	}
	// It died between a note and its cancel: the run lives, so its note goes.
	if _, err := db.ExecContext(ctx, `INSERT INTO handovers (run, scheduled, flow, input, due, state)
		SELECT id, '', workflow, '"r-7"', 0, 'asked' FROM wf_runs WHERE workflow = 'refund' AND status IN ('pending', 'active')`); err != nil {
		t.Fatal(err)
	}
	old("back", path)
	if got := states(); got != "refund:back:1 remind:back:1" {
		t.Fatalf("the notes after a second way back: %s", got)
	}
	if out := old("handover", path); out != "" {
		t.Fatalf("the old worker printed %q", out)
	}

	store, err := sqlstore.Open(db, sqlite.Dialect{})
	if err != nil {
		t.Fatal(err)
	}
	if err := store.Migrate(ctx); err != nil {
		t.Fatal(err)
	}
	eng := engine.New(store.Backend(), engine.Logger(nil))
	worker := eng.Worker()
	remind, refund := handoverFlows()
	if err := worker.Register(remind, refund); err != nil {
		t.Fatal(err)
	}
	if n, err := takeOver(ctx, db, eng, remind, refund); err != nil || n != 2 {
		t.Fatalf("took %d, %v", n, err)
	}
	if n, err := takeOver(ctx, db, eng, remind, refund); err != nil || n != 0 {
		t.Fatalf("the second time took %d, %v", n, err)
	}
	ended := make(chan error, 1)
	go func() { ended <- worker.Start(context.WithoutCancel(ctx)) }()

	limit, cancel := context.WithTimeout(ctx, time.Minute)
	defer cancel()
	claim := refund.Attach(eng, workflow.RunRef{Flow: "refund", Key: "r-7"})
	if err := eng.Idle(limit); err != nil { // the refund has come to its wait
		t.Fatal(err)
	}
	in, err := claim.Info(limit)
	if err != nil || in.Status != workflow.StatusWaiting {
		t.Fatalf("the refund is %s, %v", in.Status, err)
	}
	if rest := in.NextAt.Sub(begun); rest < 71*time.Hour || rest > 73*time.Hour {
		t.Errorf("the refund waits until %v, %v after its first start", in.NextAt, rest)
	}
	page, err := eng.Query(ctx, backend.RunQuery{Flow: "remind", Limit: 10})
	if err != nil || len(page.Runs) != 1 {
		t.Fatalf("%d reminders, %v", len(page.Runs), err)
	}
	if rest := page.Runs[0].DueAt.Sub(begun); rest < 47*time.Hour || rest > 49*time.Hour {
		t.Errorf("the reminder is due in %v, want 48 hours", rest)
	}
	if err := workflow.Send(ctx, eng, claim.Ref(), Decided, Decision{Approved: true, By: "maria"}); err != nil {
		t.Fatal(err)
	}
	if out, err := claim.Result(limit); err != nil || out != "r-7 paid, said maria" {
		t.Errorf("%q, %v", out, err)
	}
	if err := errors.Join(worker.Drain(ctx), <-ended); err != nil {
		t.Error(err)
	}
}
