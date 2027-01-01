package sqlstore

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"time"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/cron"
	"github.com/ubgo/workflow/engine/backend"
	"github.com/ubgo/workflow/journal"
	"github.com/ubgo/workflow/sqlstore/internal/dbx"
)

// schedDef is a ScheduleDef as its row holds it. Zone, Fixed and Offset are a
// backend.Zone.
type schedDef struct {
	Schema        journal.SavedFormat    `json:"schema"`
	Flow          string                 `json:"flow"`
	Name          string                 `json:"name"`
	Expr          string                 `json:"expr"`
	Zone          string                 `json:"zone,omitempty"`
	Fixed         bool                   `json:"fixed,omitempty"`
	Offset        int                    `json:"offset,omitempty"`
	Input         []byte                 `json:"input,omitempty"`
	Writer        string                 `json:"writer,omitempty"`
	Misfire       workflow.MisfirePolicy `json:"misfire,omitempty"`
	Window        time.Duration          `json:"window,omitempty"`
	SkipIfRunning bool                   `json:"skip_if_running,omitempty"`
	Jitter        time.Duration          `json:"jitter,omitempty"`
	Revision      int                    `json:"revision,omitempty"`
}

// encodeDef is a declaration as its row holds it.
func encodeDef(d workflow.ScheduleDef) ([]byte, error) {
	z := backend.ZoneOf(d.Spec.Loc)
	return json.Marshal(schedDef{
		Flow:          d.Flow,
		Name:          d.Name,
		Expr:          d.Spec.Expr,
		Zone:          z.Name,
		Fixed:         z.Fixed,
		Offset:        z.Offset,
		Input:         d.Input,
		Writer:        d.Writer,
		Misfire:       d.Misfire,
		Window:        d.Window,
		SkipIfRunning: d.SkipIfRunning,
		Jitter:        d.Jitter,
		Revision:      d.Revision,
	})
}

// decodeDef is the inverse of encodeDef.
func decodeDef(b []byte) (workflow.ScheduleDef, error) {
	var sd schedDef
	if err := json.Unmarshal(b, &sd); err != nil {
		return workflow.ScheduleDef{}, err
	}
	loc, err := backend.Zone{Name: sd.Zone, Fixed: sd.Fixed, Offset: sd.Offset}.Location()
	if err != nil {
		return workflow.ScheduleDef{}, err
	}
	return workflow.ScheduleDef{
		Flow:          sd.Flow,
		Name:          sd.Name,
		Spec:          cron.Spec{Expr: sd.Expr, Loc: loc},
		Input:         sd.Input,
		Writer:        sd.Writer,
		Misfire:       sd.Misfire,
		Window:        sd.Window,
		SkipIfRunning: sd.SkipIfRunning,
		Jitter:        sd.Jitter,
		Revision:      sd.Revision,
	}, nil
}

// schedCols are the columns scanSched reads, in this order.
const schedCols = "def, hash, revision, next_at, paused, last_tick, last_run, writes, flow, name"

// scanSched reads a row of schedCols. Of def it sets the flow, the name and the
// revision, which have columns of their own; the caller decodes the rest, so a def
// that cannot be read hides nothing else of its row. A row with a number column that
// holds none is an unreadSched with its flow and name.
func scanSched(sc scanner) (r backend.ScheduleRow, def []byte, err error) {
	var (
		rev, next, paused, tick int64
		last                    sql.NullString
		nums                    dbx.Numbers
	)
	if err := sc.Scan(&def, &r.Hash, nums.Into("revision", &rev), nums.Into("next_at", &next), nums.Into("paused", &paused),
		nums.Into("last_tick", &tick), &last, nums.Into("writes", &r.Writes), &r.Def.Flow, &r.Def.Name); err != nil {
		return r, nil, err
	}
	r.Def.Revision = int(rev)
	r.Next = fromNanos(next)
	r.Paused = paused == 1
	r.LastTick = fromNanos(tick)
	r.LastRun = workflow.RunID(last.String)
	if err := nums.Take(); err != nil {
		return r, def, unreadSched{flow: r.Def.Flow, name: r.Def.Name, err: err}
	}
	return r, def, nil
}

func schedNotFound(flow, name string) error {
	return fmt.Errorf("%w: schedule %s of flow %s", journal.ErrNotFound, name, flow)
}

// lockSched reads and locks one schedule row; nil when there is none. Its Def has
// the flow, the name and the revision alone, so a row whose def cannot be read can
// still be replaced. So can one with a number column that holds none: that counts as 0, but
// the revision, without which a worker with the old code would replace what an operator
// puts, is then taken from the def. unread says what was wrong with such a row.
func (x *sqlTx) lockSched(flow, name string) (row *backend.ScheduleRow, unread error, err error) {
	q := "SELECT " + schedCols + " FROM {schedules} WHERE flow = ? AND name = ?" + x.forUpdate()
	r, def, err := scanSched(x.queryRow(q, flow, name))
	if errors.Is(err, sql.ErrNoRows) {
		return nil, nil, nil
	}
	if bad := (unreadSched{}); errors.As(err, &bad) {
		if d, err := decodeDef(def); err == nil {
			r.Def.Revision = d.Revision
		}
		return &r, bad.err, nil
	}
	if err != nil {
		return nil, nil, err
	}
	return &r, nil, nil
}

// insertSched writes the row of a new schedule.
func (x *sqlTx) insertSched(r backend.ScheduleRow) error {
	args, err := schedArgs(r)
	if err != nil {
		return err
	}
	q := "INSERT INTO {schedules} (" + schedCols + `)
		VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)`
	_, err = x.exec(q, args...)
	return err
}

// updateSched rewrites a schedule's row.
func (x *sqlTx) updateSched(r backend.ScheduleRow) error {
	args, err := schedArgs(r)
	if err != nil {
		return err
	}
	q := `UPDATE {schedules}
		SET def = ?, hash = ?, revision = ?, next_at = ?, paused = ?, last_tick = ?, last_run = ?, writes = ?
		WHERE flow = ? AND name = ?`
	_, err = x.exec(q, args...)
	return err
}

// schedArgs are the values of schedCols.
func schedArgs(r backend.ScheduleRow) ([]any, error) {
	def, err := encodeDef(r.Def)
	if err != nil {
		return nil, err
	}
	return []any{
		string(def),
		r.Hash,
		r.Def.Revision,
		nanos(r.Next),
		boolInt(r.Paused),
		nanos(r.LastTick),
		orNull(string(r.LastRun)),
		r.Writes,
		r.Def.Flow,
		r.Def.Name,
	}, nil
}

// PutSchedule implements backend.Scheduler. Code changes a schedule under a
// higher revision only: ErrMisuse when it declares something else under the same
// one. An operator changes the spec, the input and the options, and leaves the
// revision, the pause and the last tick; a name nobody declared gets revision 0.
func (b *Backend) PutSchedule(ctx context.Context, row backend.ScheduleRow, byOperator bool) error {
	return b.s.inTxKeyed(ctx, func(x *sqlTx) error {
		old, unread, err := x.lockSched(row.Def.Flow, row.Def.Name)
		if err != nil {
			return err
		}
		now, err := x.now()
		if err != nil {
			return err
		}
		row.Writes = 1
		if old != nil {
			row.Writes = old.Writes + 1
		}
		if old != nil && !old.Next.IsZero() && !old.Next.After(now) {
			row.Next = old.Next // due: the tick is still to fire, or to be passed over by its misfire policy
		}
		switch {
		case old == nil && byOperator: // no hash: code never declared it
			row.Def.Revision, row.Hash = 0, ""
			return x.insertSched(row)
		case old == nil:
			return x.insertSched(row)
		case byOperator:
			row.Def.Revision, row.Hash = old.Def.Revision, old.Hash
			row.Paused, row.LastTick, row.LastRun = old.Paused, old.LastTick, old.LastRun
			return x.updateSched(row)
		case row.Def.Revision > old.Def.Revision || old.Hash == "": // an operator's row is below every declaration
			row.Paused, row.LastTick, row.LastRun = old.Paused, old.LastTick, old.LastRun
			return x.updateSched(row)
		case row.Def.Revision == old.Def.Revision && row.Hash != old.Hash:
			return fmt.Errorf("%w: schedule %s of flow %s is declared otherwise under revision %d: raise its Revision",
				journal.ErrMisuse, row.Def.Name, row.Def.Flow, row.Def.Revision)
		case unread != nil: // the same declaration again mends nothing, so somebody must hear of it
			b.s.warnUnread(ctx, "sqlstore: a schedule could not be read and starts nothing until it is declared with a higher Revision",
				unread, slog.String("flow", row.Def.Flow), slog.String("schedule", row.Def.Name))
		}
		return nil
	})
}

// DeleteSchedule implements backend.Scheduler: ErrNotFound when there is none.
func (b *Backend) DeleteSchedule(ctx context.Context, flow, name string) error {
	n, err := b.execSched(ctx, "DELETE FROM {schedules} WHERE flow = ? AND name = ?", flow, name)
	if err == nil && n == 0 {
		err = schedNotFound(flow, name)
	}
	return err
}

// ListSchedules implements backend.Scheduler: all of them, by flow and name.
func (b *Backend) ListSchedules(ctx context.Context) ([]backend.ScheduleRow, error) {
	p, err := b.schedules(ctx, "SELECT "+schedCols+" FROM {schedules} ORDER BY flow, name")
	if err != nil {
		return nil, err
	}
	return p.rows, p.damaged()
}

// FireDue implements backend.Scheduler: up to n schedules that are due by the
// database's clock, those that are due longest first, none for an n of 0 or below. It changes none: Advance does. A
// row it cannot read stays as it is and is logged, and the next ones are read in
// its place.
func (b *Backend) FireDue(ctx context.Context, n int) ([]backend.ScheduleRow, error) {
	if n = backend.UpTo(n); n == 0 {
		return nil, nil
	}
	now, err := b.s.Now(ctx)
	if err != nil {
		return nil, err
	}
	q := "SELECT " + schedCols + `
		FROM {schedules}
		WHERE paused = 0 AND next_at > 0 AND next_at <= ? AND (next_at, flow, name) > (?, ?, ?)
		ORDER BY next_at, flow, name
		LIMIT ?`
	var (
		out        []backend.ScheduleRow
		at         int64 // of the last row that was read, as flow and name
		flow, name string
	)
	for {
		p, err := b.schedules(ctx, q, nanos(now), at, flow, name, n-len(out))
		if err != nil {
			return nil, err
		}
		out = append(out, p.rows...)
		for _, u := range p.unread {
			b.s.warnUnread(ctx, "sqlstore: a due schedule could not be read and starts nothing", u.err,
				slog.String("flow", u.flow), slog.String("schedule", u.name))
		}
		if len(p.unread) == 0 {
			return out, nil
		}
		at, flow, name = p.lastAt, p.last.Flow, p.last.Name
	}
}

// schedPage is what one read of schedCols found.
type schedPage struct {
	rows   []backend.ScheduleRow
	unread []unreadSched
	last   workflow.ScheduleDef // the last row's flow and name, read or not
	lastAt int64                // its next_at
}

// unreadSched is a schedule whose def, or a number column of it, cannot be read.
type unreadSched struct {
	flow, name string
	err        error
}

func (u unreadSched) Error() string {
	return fmt.Sprintf("sqlstore: schedule %s of flow %s: %v", u.name, u.flow, u.err)
}

func (u unreadSched) Unwrap() error { return u.err }

// damaged names the schedules that could not be read; nil when there are none.
func (p schedPage) damaged() error {
	if len(p.unread) == 0 {
		return nil
	}
	e := &backend.DamagedError{}
	var errs []error
	for _, u := range p.unread {
		e.Names = append(e.Names, u.flow+"/"+u.name)
		errs = append(errs, u)
	}
	e.Err = errors.Join(errs...)
	return e
}

// schedules runs a read of schedCols.
func (b *Backend) schedules(ctx context.Context, q string, args ...any) (p schedPage, err error) {
	err = b.s.query(ctx, q, args, func(rows *sql.Rows) error {
		r, def, err := scanSched(rows)
		p.last, p.lastAt = r.Def, nanos(r.Next)
		var bad unreadSched
		if errors.As(err, &bad) {
			p.unread = append(p.unread, bad)
			return nil // the others are read
		}
		if err != nil {
			return err
		}
		if r.Def, err = decodeDef(def); err != nil {
			p.unread = append(p.unread, unreadSched{flow: p.last.Flow, name: p.last.Name, err: err})
			return nil // the others are read
		}
		p.rows = append(p.rows, r)
		return nil
	})
	return p, err
}

// execSched writes schedule rows with one statement, in a transaction that is run
// again like any other, and answers how many it wrote.
func (b *Backend) execSched(ctx context.Context, q string, args ...any) (n int64, err error) {
	err = b.s.inTx(ctx, func(x *sqlTx) error {
		n, err = x.exec(q, args...)
		return err
	})
	return n, err
}

// Advance implements backend.Scheduler: it moves the next fire time from that of
// seen to next in one statement, and reports whether the row was still as seen. Of
// several workers that saw the same tick, one gets true, and none when PutSchedule
// wrote the row since.
func (b *Backend) Advance(ctx context.Context, seen backend.ScheduleRow, next, tick time.Time, run workflow.RunID) (bool, error) {
	row := seenArgs(seen)
	q, args := "UPDATE {schedules} SET next_at = ?"+asSeen, append([]any{nanos(next)}, row...)
	if !tick.IsZero() {
		q = "UPDATE {schedules} SET next_at = ?, last_tick = ?, last_run = ?" + asSeen
		args = append([]any{nanos(next), nanos(tick), orNull(string(run))}, row...)
	}
	n, err := b.execSched(ctx, q, args...)
	return n == 1, err
}

// asSeen picks a schedule that is as it was read; seenArgs are its values.
const asSeen = " WHERE flow = ? AND name = ? AND next_at = ? AND writes = ?"

func seenArgs(r backend.ScheduleRow) []any {
	return []any{r.Def.Flow, r.Def.Name, nanos(r.Next), r.Writes}
}

// AsSeen implements backend.Scheduler: whether seen may still start its ticks.
func (b *Backend) AsSeen(ctx context.Context, seen backend.ScheduleRow) (there bool, err error) {
	err = b.s.query(ctx, "SELECT flow FROM {schedules}"+asSeen+" AND paused = 0", seenArgs(seen), func(*sql.Rows) error {
		there = true
		return nil
	})
	return there, err
}

// SetSchedulePaused implements backend.Scheduler: ErrNotFound when there is none.
func (b *Backend) SetSchedulePaused(ctx context.Context, flow, name string, paused bool) error {
	n, err := b.execSched(ctx, "UPDATE {schedules} SET paused = ? WHERE flow = ? AND name = ?", boolInt(paused), flow, name)
	if err == nil && n == 0 { // a row whose value did not change is counted too
		err = schedNotFound(flow, name)
	}
	return err
}
