// Command v02handover is the last release of the shop on v0.2: it can hand the
// work that waits for days to the new program, and take it back. The tests run
// it on the v0.2 library with "shop", "handover" and "back".
package main

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"log"
	"os"
	"time"

	"github.com/ubgo/sqlb"
	driversqlite "github.com/ubgo/sqlb/contrib/driver-sqlite"
	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/sqlstore"
)

const decideWithin = 72 * time.Hour

func say(what string) func(context.Context, []byte) ([]byte, error) {
	return func(_ context.Context, in []byte) ([]byte, error) {
		fmt.Printf("%s %s\n", what, in)
		return []byte(`"done"`), nil
	}
}

var (
	remind = workflow.Workflow{Name: "remind", Steps: []workflow.Step{{Name: "mail", Run: say("remind")}}}
	refund = workflow.Workflow{Name: "refund", Steps: []workflow.Step{
		{Name: "decided", Wait: &workflow.WaitSpec{Event: "decided", Timeout: decideWithin}},
		{Name: "pay", After: []string{"decided"}, Run: say("pay")},
	}}
)

var open = []workflow.Status{workflow.StatusScheduled, workflow.StatusQueued, workflow.StatusRunning, workflow.StatusWaiting, workflow.StatusRetrying}

// snippet:give
// giveAway writes a note for each run that waits for days, and cancels it. It
// returns how many runs are still open; call it until that is 0. Nothing may
// start runs or send events meanwhile.
func giveAway(ctx context.Context, c *sqlstore.Client, db *sql.DB) (int, error) {
	n := 0
	q := workflow.RunQuery{Statuses: open}
	for {
		page, err := c.Runs(ctx, q)
		if err != nil {
			return 0, err
		}
		for _, r := range page.Runs {
			n++
			var due time.Time
			switch {
			case r.Workflow == "remind" && r.Status == workflow.StatusScheduled:
				due = r.RunAt
			case r.Workflow == "refund" && r.Status == workflow.StatusWaiting:
				due = r.EnqueuedAt.Add(decideWithin) // the wait is its first step, so StartedAt is empty
			}
			if time.Until(due) < time.Minute {
				continue // it ends by itself, or is about to run: wait for it
			}
			// The note comes first: a crash after the cancel then loses nothing.
			if _, err := db.ExecContext(ctx, `INSERT INTO handovers (run, scheduled, flow, input, due, state) VALUES ($1, $2, $3, $4, $5, 'asked')
				ON CONFLICT (run, scheduled) DO NOTHING`, string(r.Ref.RunID), string(r.Ref.ScheduledID), r.Workflow, string(r.Payload), due.Unix()); err != nil {
				return 0, err
			}
			if err := c.Cancel(ctx, r.Ref); err != nil {
				return 0, err
			}
		}
		if page.Next == "" {
			return n, confirm(ctx, c, db)
		}
		q.Cursor = page.Next
	}
}

// confirm makes a note ready when its run is really cancelled, because Cancel
// returns no error for a run that ended by itself first.
func confirm(ctx context.Context, c *sqlstore.Client, db *sql.DB) error {
	asked, err := notes(ctx, db, `SELECT run, scheduled, flow, input, due FROM handovers WHERE state = 'asked'`)
	if err != nil {
		return err
	}
	for _, a := range asked {
		page, err := c.Runs(ctx, workflow.RunQuery{Ref: a.ref})
		if err != nil {
			return err
		}
		if len(page.Runs) != 1 {
			return fmt.Errorf("the run of the note %v is gone", a.ref)
		}
		state := "asked"
		switch r := page.Runs[0]; {
		case r.Status == workflow.StatusCancelled && a.flow == "remind" && !r.StartedAt.IsZero():
			state = "look" // cut in the middle of the mail: a person decides
		case r.Status == workflow.StatusCancelled:
			state = "ready"
		case r.Status.IsTerminal():
			state = "over"
		}
		if _, err := db.ExecContext(ctx, `UPDATE handovers SET state = $1 WHERE run = $2 AND scheduled = $3`, state, string(a.ref.RunID), string(a.ref.ScheduledID)); err != nil {
			return err
		}
	}
	return nil
}

// snippet:end

type note struct {
	ref   workflow.RunRef
	flow  string
	input []byte
	due   time.Time
}

func notes(ctx context.Context, db interface {
	QueryContext(ctx context.Context, q string, args ...any) (*sql.Rows, error)
}, q string) ([]note, error) {
	rows, err := db.QueryContext(ctx, q)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var all []note
	for rows.Next() {
		var n note
		var run, scheduled, input string
		var due int64
		if err := rows.Scan(&run, &scheduled, &n.flow, &input, &due); err != nil {
			return nil, err
		}
		n.ref = workflow.RunRef{RunID: workflow.RunID(run), ScheduledID: workflow.ScheduledID(scheduled)}
		n.input, n.due = []byte(input), time.Unix(due, 0)
		all = append(all, n)
	}
	return all, rows.Err()
}

// snippet:back
// takeBack starts again what was given away and not taken, when the move is
// called off. A refund gets its full three days again.
func takeBack(ctx context.Context, c *sqlstore.Client, db *sql.DB) error {
	// giveAway may have died after a cancel, with the note not ready yet.
	if err := confirm(ctx, c, db); err != nil {
		return err
	}
	tx, err := db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	// Still asked: it died before the cancel, so the run was never given away.
	if _, err := tx.ExecContext(ctx, `DELETE FROM handovers WHERE state = 'asked'`); err != nil {
		return err
	}
	ready, err := notes(ctx, tx, `UPDATE handovers SET state = 'back' WHERE state = 'ready' RETURNING run, scheduled, flow, input, due`)
	if err != nil {
		return err
	}
	for _, n := range ready {
		job := workflow.Job{Workflow: n.flow, Payload: n.input}
		if n.flow == "remind" {
			job.RunAt = n.due
		}
		if _, err := c.EnqueueTx(ctx, tx, job); err != nil {
			return err
		}
	}
	return tx.Commit()
}

// snippet:end

func run(ctx context.Context, what, path string) error {
	db, err := driversqlite.Open(path)
	if err != nil {
		return err
	}
	defer db.Close()
	// snippet:table
	// One row for each run that is handed over. The release before the move makes it.
	const table = `CREATE TABLE IF NOT EXISTS handovers (
		run TEXT NOT NULL, scheduled TEXT NOT NULL, -- the old run
		flow TEXT NOT NULL, input TEXT NOT NULL,
		due BIGINT NOT NULL,                        -- when it runs, or stops waiting
		state TEXT NOT NULL,                        -- asked, ready, taken; back (called off), over (ended by itself), look
		PRIMARY KEY (run, scheduled))`
	// snippet:end
	if _, err := db.ExecContext(ctx, table); err != nil {
		return err
	}
	opts := []sqlstore.Option{sqlstore.WithPollInterval(20 * time.Millisecond)}
	if what == "handover" {
		opts = append(opts, sqlstore.WithoutScheduler())
	}
	c, err := sqlstore.New(db, sqlb.SQLiteDialect{}, opts...)
	if err != nil {
		return err
	}
	if err := c.Migrate(ctx); err != nil {
		return err
	}
	if err := errors.Join(c.Register(remind), c.Register(refund), c.Start(ctx)); err != nil {
		return err
	}
	defer c.Stop()
	switch what {
	case "shop":
		return shop(ctx, c)
	case "back":
		return takeBack(ctx, c, db)
	}
	for {
		if n, err := giveAway(ctx, c, db); n == 0 || err != nil {
			return err
		}
		time.Sleep(50 * time.Millisecond)
	}
}

// shop leaves a reminder for the day after tomorrow, one that is due in a
// second, and a refund that waits for the desk.
func shop(ctx context.Context, c *sqlstore.Client) error {
	_, err1 := c.Enqueue(ctx, workflow.Job{Workflow: "remind", Payload: []byte(`"bob"`), RunAt: time.Now().Add(48 * time.Hour)})
	ref, err2 := c.Enqueue(ctx, workflow.Job{Workflow: "refund", Payload: []byte(`"r-7"`)})
	if err := errors.Join(err1, err2); err != nil {
		return err
	}
	for {
		st, err := c.Status(ctx, ref)
		if err != nil {
			return err
		}
		if st == workflow.StatusWaiting {
			break
		}
		time.Sleep(20 * time.Millisecond)
	}
	// last, so that it is left for the hand-over however slow this machine is
	_, err := c.Enqueue(ctx, workflow.Job{Workflow: "remind", Payload: []byte(`"alice"`), RunAt: time.Now().Add(time.Second)})
	return err
}

func main() {
	ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
	defer cancel()
	if err := run(ctx, os.Args[1], os.Args[2]); err != nil {
		log.Fatal(err)
	}
}
