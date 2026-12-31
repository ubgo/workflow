package sqlstore

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"time"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/cron"
	"github.com/ubgo/workflow/engine/backend"
	"github.com/ubgo/workflow/journal"
)

// schedDef is a ScheduleDef as its row holds it: the time zone by name
// (and its offset, for a zone made with time.FixedZone that no zone
// database names).
type schedDef struct {
	Flow          string                 `json:"flow"`
	Name          string                 `json:"name"`
	Expr          string                 `json:"expr"`
	Zone          string                 `json:"zone,omitempty"`
	Offset        int                    `json:"offset,omitempty"`
	Input         []byte                 `json:"input,omitempty"`
	Writer        string                 `json:"writer,omitempty"`
	Misfire       workflow.MisfirePolicy `json:"misfire,omitempty"`
	Window        time.Duration          `json:"window,omitempty"`
	SkipIfRunning bool                   `json:"skip_if_running,omitempty"`
	Jitter        time.Duration          `json:"jitter,omitempty"`
	Revision      int                    `json:"revision,omitempty"`
}

func encodeDef(d workflow.ScheduleDef) ([]byte, error) {
	sd := schedDef{Flow: d.Flow, Name: d.Name, Expr: d.Spec.Expr, Input: d.Input, Writer: d.Writer, Misfire: d.Misfire, Window: d.Window,
		SkipIfRunning: d.SkipIfRunning, Jitter: d.Jitter, Revision: d.Revision}
	if d.Spec.Loc != nil {
		sd.Zone = d.Spec.Loc.String()
		_, sd.Offset = time.Unix(0, 0).In(d.Spec.Loc).Zone()
	}
	return json.Marshal(sd)
}

func decodeDef(b []byte) (workflow.ScheduleDef, error) {
	var sd schedDef
	if err := json.Unmarshal(b, &sd); err != nil {
		return workflow.ScheduleDef{}, err
	}
	d := workflow.ScheduleDef{Flow: sd.Flow, Name: sd.Name, Spec: cron.Spec{Expr: sd.Expr}, Input: sd.Input, Writer: sd.Writer, Misfire: sd.Misfire,
		Window: sd.Window, SkipIfRunning: sd.SkipIfRunning, Jitter: sd.Jitter, Revision: sd.Revision}
	if sd.Zone != "" {
		loc, err := time.LoadLocation(sd.Zone)
		if err != nil {
			loc = time.FixedZone(sd.Zone, sd.Offset)
		}
		d.Spec.Loc = loc
	}
	return d, nil
}

const schedCols = "def, hash, revision, next_at, paused, last_tick, last_run"

func scanSched(sc interface{ Scan(...any) error }) (backend.ScheduleRow, error) {
	var (
		r                       backend.ScheduleRow
		def                     []byte
		defText                 string
		rev, next, paused, tick int64
		last                    sql.NullString
	)
	if err := sc.Scan(&defText, &r.Hash, &rev, &next, &paused, &tick, &last); err != nil {
		return r, err
	}
	def = []byte(defText)
	d, err := decodeDef(def)
	if err != nil {
		return r, fmt.Errorf("sqlstore: schedule row: %w", err)
	}
	r.Def, r.Next, r.Paused, r.LastTick, r.LastRun = d, fromNanos(next), paused == 1, fromNanos(tick), workflow.RunID(last.String)
	return r, nil
}

func schedNotFound(flow, name string) error {
	return fmt.Errorf("%w: schedule %s of flow %s", journal.ErrNotFound, name, flow)
}

// lockSched reads and locks one schedule row; nil when there is none.
func (x *sqlTx) lockSched(flow, name string) (*backend.ScheduleRow, error) {
	s := x.s
	q := s.sql("SELECT " + schedCols + " FROM " + s.name(tblSchedules) + " WHERE flow = ? AND name = ?" + s.forUpdate())
	r, err := scanSched(x.tx.QueryRowContext(x.ctx, q, flow, name))
	if errors.Is(err, sql.ErrNoRows) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	return &r, nil
}

// writeSched inserts or rewrites a schedule row.
func (x *sqlTx) writeSched(r backend.ScheduleRow, insert bool) error {
	s := x.s
	def, err := encodeDef(r.Def)
	if err != nil {
		return err
	}
	var last any
	if r.LastRun != "" {
		last = string(r.LastRun)
	}
	args := []any{string(def), r.Hash, r.Def.Revision, nanos(r.Next), boolInt(r.Paused), nanos(r.LastTick), last, r.Def.Flow, r.Def.Name}
	q := "UPDATE " + s.name(tblSchedules) + " SET def = ?, hash = ?, revision = ?, next_at = ?, paused = ?, last_tick = ?, last_run = ? WHERE flow = ? AND name = ?"
	if insert {
		q = "INSERT INTO " + s.name(tblSchedules) + " (" + schedCols + ", flow, name) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)"
	}
	_, err = x.tx.ExecContext(x.ctx, s.sql(q), args...)
	return err
}

// PutSchedule implements backend.Scheduler, under the rules of the memory
// backend: code writes under a higher revision only; an operator changes
// spec, input and options and keeps revision, hash, pause and last tick, and
// puts a name nobody declared at revision 0.
func (b *Backend) PutSchedule(ctx context.Context, row backend.ScheduleRow, byOperator bool) error {
	return b.s.inTxKeyed(ctx, func(_ context.Context, x *sqlTx) error {
		old, err := x.lockSched(row.Def.Flow, row.Def.Name)
		if err != nil {
			return err
		}
		now, err := x.now()
		if err != nil {
			return err
		}
		if old != nil && !old.Next.IsZero() && !old.Next.After(now) {
			row.Next = old.Next // due: the tick is still to fire, or to be passed over by its misfire policy
		}
		switch {
		case old == nil && byOperator: // no hash: code never declared it
			row.Def.Revision, row.Hash = 0, ""
			return x.writeSched(row, true)
		case old == nil:
			return x.writeSched(row, true)
		case byOperator:
			row.Def.Revision, row.Hash, row.Paused, row.LastTick, row.LastRun = old.Def.Revision, old.Hash, old.Paused, old.LastTick, old.LastRun
			return x.writeSched(row, false)
		case row.Def.Revision > old.Def.Revision || old.Hash == "": // an operator's row is below every declaration
			row.Paused, row.LastTick, row.LastRun = old.Paused, old.LastTick, old.LastRun
			return x.writeSched(row, false)
		case row.Def.Revision == old.Def.Revision && row.Hash != old.Hash:
			return fmt.Errorf("%w: schedule %s of flow %s is declared otherwise under revision %d: raise its Revision", journal.ErrMisuse,
				row.Def.Name, row.Def.Flow, row.Def.Revision)
		}
		return nil
	})
}

// DeleteSchedule implements backend.Scheduler.
func (b *Backend) DeleteSchedule(ctx context.Context, flow, name string) error {
	s := b.s
	n, err := b.execSched(ctx, "DELETE FROM "+s.name(tblSchedules)+" WHERE flow = ? AND name = ?", flow, name)
	if err == nil && n == 0 {
		err = schedNotFound(flow, name)
	}
	return err
}

// ListSchedules implements backend.Scheduler.
func (b *Backend) ListSchedules(ctx context.Context) ([]backend.ScheduleRow, error) {
	s := b.s
	return b.schedules(ctx, "SELECT "+schedCols+" FROM "+s.name(tblSchedules)+" ORDER BY flow, name")
}

// FireDue implements backend.Scheduler: by the database's clock.
func (b *Backend) FireDue(ctx context.Context, n int) ([]backend.ScheduleRow, error) {
	if n == 0 {
		return nil, nil
	}
	s := b.s
	now, err := s.Now(ctx)
	if err != nil {
		return nil, err
	}
	q := "SELECT " + schedCols + " FROM " + s.name(tblSchedules) + " WHERE paused = 0 AND next_at > 0 AND next_at <= ? ORDER BY flow, name"
	args := []any{nanos(now)}
	if n > 0 {
		q += " LIMIT ?"
		args = append(args, n)
	}
	return b.schedules(ctx, q, args...)
}

func (b *Backend) schedules(ctx context.Context, q string, args ...any) ([]backend.ScheduleRow, error) {
	s := b.s
	var out []backend.ScheduleRow
	err := s.query(ctx, q, args, func(rows *sql.Rows) error {
		r, err := scanSched(rows)
		if err != nil {
			return err
		}
		out = append(out, r)
		return nil
	})
	if err != nil {
		return nil, err
	}
	return out, nil
}

// execSched writes schedule rows with one statement, in a write like any
// other (its turn at the gate, its retry), and answers how many it wrote.
func (b *Backend) execSched(ctx context.Context, q string, args ...any) (n int64, err error) {
	err = b.s.inTx(ctx, func(_ context.Context, x *sqlTx) error {
		res, err := x.tx.ExecContext(x.ctx, x.s.sql(q), args...)
		if err != nil {
			return err
		}
		n, err = res.RowsAffected()
		return err
	})
	return n, err
}

// Advance implements backend.Scheduler: one compare-and-set statement on
// the next fire time.
func (b *Backend) Advance(ctx context.Context, flow, name string, prev, next, tick time.Time, run workflow.RunID) (bool, error) {
	s := b.s
	q := "UPDATE " + s.name(tblSchedules) + " SET next_at = ? WHERE flow = ? AND name = ? AND next_at = ?"
	args := []any{nanos(next), flow, name, nanos(prev)}
	if !tick.IsZero() {
		var last any
		if run != "" {
			last = string(run)
		}
		q = "UPDATE " + s.name(tblSchedules) + " SET next_at = ?, last_tick = ?, last_run = ? WHERE flow = ? AND name = ? AND next_at = ?"
		args = []any{nanos(next), nanos(tick), last, flow, name, nanos(prev)}
	}
	n, err := b.execSched(ctx, q, args...)
	return n == 1, err
}

// SetSchedulePaused implements backend.Scheduler.
func (b *Backend) SetSchedulePaused(ctx context.Context, flow, name string, paused bool) error {
	s := b.s
	n, err := b.execSched(ctx, "UPDATE "+s.name(tblSchedules)+" SET paused = ? WHERE flow = ? AND name = ?", boolInt(paused), flow, name)
	if err == nil && n == 0 {
		// SQLite counts a row whose value did not change; Postgres too. No
		// row is a missing schedule.
		err = schedNotFound(flow, name)
	}
	return err
}
