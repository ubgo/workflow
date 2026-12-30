# Handing over work that waits

Maria wants to change her shop from v0.2 to v0.3 tonight. The old worker must finish its runs first, because v0.3 cannot read them. Most are over in a minute. But Bob's reminder is due the day after tomorrow, and a refund waits up to three days for the desk. She does not want to close the shop until then.

So the old program gives this work away. For each such run it writes a note, and cancels the run. The new program reads the notes and starts the work again, with the time it has left. This page shows both sides. It is one part of [the change-over](moving-from-v0.2.md#the-change-over-on-a-database), so read that first.

You do not need this page if all your runs end within the time you can close.

## What can be handed over

A run can go when its input says all there is to do. Two kinds fit:

- **A delayed run.** Nothing has happened yet.
- **A run that waits, and whose steps before the wait need not run again.** The refund waits in its first step. If a mail went out before the wait, the new flow needs a way to begin after it, for example a field in its input.

Do not hand over a run between two tries or in the middle of a step. Wait for it.

## The notes

The last release on v0.2, some days before the move, makes one table:

<!-- snippet: examples/moving-from-v0.2/testdata/v02handover/main.go#table -->
```go
// One row for each run that is handed over. The release before the move makes it.
const table = `CREATE TABLE IF NOT EXISTS handovers (
	run TEXT NOT NULL, scheduled TEXT NOT NULL, -- the old run
	flow TEXT NOT NULL, input TEXT NOT NULL,
	due BIGINT NOT NULL,                        -- when it runs, or stops waiting
	state TEXT NOT NULL,                        -- asked, ready, taken; back (called off), over (ended by itself), look
	PRIMARY KEY (run, scheduled))`
```

This release also gets a second way to start its worker, without the scheduler, which calls the function below until it returns 0. Then the worker stops.

## The old program gives away

<!-- snippet: examples/moving-from-v0.2/testdata/v02handover/main.go#give -->
```go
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
```

Three things make it safe:

- **The note comes before the cancel.** If the program dies between the two, the run is still there, and the next call finds both.
- **A note is ready only when the run is really cancelled.** `Cancel` in v0.2 also returns no error for a run that ended by itself a moment before. Without the second look, Alice would get her reminder twice.
- **Nothing else acts meanwhile.** Close the web handlers first, also those that send the desk's decision. A decision that comes between the look and the cancel would be lost, or the payment would be cut in the middle.

A note with the state `look` is a reminder that was cut while it ran. See whether the mail went out, and set the note to `ready` or `over`.

## The new program takes over

Call this once, after the new worker is registered and before the web handlers open. It uses [`eng.Tx`](https://pkg.go.dev/github.com/ubgo/workflow/engine#Engine.Tx), so the notes must be in the database of the new tables:

<!-- snippet: examples/moving-from-v0.2/handover_test.go#take -->
```go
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
```

If it stops halfway, nothing is taken and nothing is started. Call it again.

The refund has waited for a part of its three days already. Its new input carries the end of the wait, and the flow works out the rest:

<!-- snippet: examples/moving-from-v0.2/handover_test.go#rest -->
```go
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
```

The clock is read in a `Run`, since a flow must [decide only on what is saved](../concepts/determinism.md).

## The evening, with a hand-over

1. Close the web handlers and stop all old workers.
2. Start the last old worker with the hand-over, and wait until it stops by itself.
3. Check: `left` from [the change-over](moving-from-v0.2.md#the-change-over-on-a-database) is empty, and no note is `asked` or `look`.
4. Start one new worker, let it take over, then start the rest. Now no note is `ready`, and the shop opens.

## Calling it off

Before step 4 Maria can still go back. The cancelled runs do not come back by themselves, so the old program takes its own notes:

<!-- snippet: examples/moving-from-v0.2/testdata/v02handover/main.go#back -->
```go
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
```

It confirms first. If the hand-over died right after a cancel, that note still says `asked`, and the run would be lost without this line.

After step 4 the way back is the same road in the other direction: the new program gives away what waits, and the old one takes it. If you want to have that road, write and try both functions in both programs before the evening.

A test goes through all of this on one file, with both versions: [handover_test.go](../../examples/moving-from-v0.2/handover_test.go).

## Pitfalls

- **`StartedAt` for the end of a wait.** In v0.2 it is empty when the wait is the first step. Count from `EnqueuedAt` then, as above. If steps come before the wait, `StartedAt` is a little too early when one of them was tried again.
- **A `Timeout` of 0.** It means "wait for ever". When the time is over, use a second instead.
- **Old keys.** If the old run had a key, give the new one the same, so that a second click finds it. If two open runs would then have one key, `takeOver` stops with `ErrKeyConflict` and takes nothing: look at the two, and set one note to `over`.
- **`KeepKey`, and a second move.** A cancelled run holds such a key too. If you move, go back and move again, `takeOver` stops with `ErrKeyConflict` at a refund it took the first time. If you may go back, keep the ref of the new run in your own table, send to that, and leave `KeepKey` out.
- **No rehearsal.** Try it on a copy of the live database, with the mail and the bank switched off, and count the notes.

## Next

- [Moving from v0.2](moving-from-v0.2.md): the code, the names, and the plan for the evening.
- [Operations](operations.md): look at the runs after the move.
