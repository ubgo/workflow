package sqlstore

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"sort"
	"strings"

	"github.com/ubgo/sqlb"
)

// Workflow versions for rolling deploys (LO-11). A run records the
// Workflow.Version of the client that enqueued it in <prefix>run_versions
// (migration 010; no row means version zero, so runs written before 010
// and unversioned runs cost nothing). A client admits, claims and
// advances only runs whose version its own definition runs
// (Workflow.RunsVersion): admission and claims filter in SQL
// (versionWhere), and every transition that applies the client's step
// graph to a run it did not claim (a sleep ending, a signal delivered, a
// run timeout, a failure handler taken over) checks first (runsRun). A
// run no live worker may run waits, as a run of an unregistered workflow
// does.
//
// A run's step rows are written when it is admitted, from the admitting
// client's definition, which need not be the one that finishes it: a v1
// node may admit a v1 run that a v2 worker (MinVersion 0) then drains.
// Every later transition reads the rows, never only the definition: the
// run succeeds when every one of its rows is done (allDone), and a worker
// claims only the steps its definition has (ownStepsWhere), so an old
// worker leaves a step only newer code knows to a newer worker. A
// definition newer than the run first brings the run's rows to its own
// steps (alignSteps): it adds the steps it has and the run lacks, and
// marks the unfinished steps it does not have cancelled, which drops them
// from the run for good. A row is added at most once and cancelled at
// most once, so two definitions newer than the run, each with a step the
// other lacks, cannot undo each other: the run ends with the steps both
// keep. A newer definition thus drains an old run with its own steps
// whichever definition admitted it, as the Redis driver (which runs a
// claimed run whole) and the memory driver (one definition per process)
// do.

// tblRunVersion is migration 010's table.
//
//ds:def id=sql-tblrunversion-snc77g9q owner=@khanakia stability=stable
const tblRunVersion = "run_versions"

// insertVersion records a run's version in tx; nothing for version zero.
func (c *Client) insertVersion(ctx context.Context, tx *sql.Tx, reg *registered, id string) error {
	if reg.stub || reg.wf.Version == 0 {
		return nil
	}
	_, err := c.st.exec(ctx, tx, "INSERT INTO {run_versions} (run_id, version) VALUES (?, ?)", id, reg.wf.Version)
	return err
}

// runVersion reads run id's version; zero when it has none.
func (c *Client) runVersion(ctx context.Context, x sqlb.DBTX, id string) (int, error) {
	var v int64
	err := c.st.one(ctx, x, "SELECT version FROM {run_versions} WHERE run_id = ?", []any{id}, &v)
	if errors.Is(err, sqlb.ErrNoRows) {
		return 0, nil
	}
	if err != nil {
		return 0, fmt.Errorf("sqlstore: read run version: %w", err)
	}
	return int(v), nil
}

// runsRun returns this client's definition of row's workflow when that
// definition runs row's version, and nil otherwise (or when the workflow
// is not registered here), so the caller leaves the run to a client that
// runs it.
func (c *Client) runsRun(ctx context.Context, x sqlb.DBTX, row *runRow) (*registered, error) {
	reg := c.reg(row.workflow)
	if reg == nil {
		return nil, nil
	}
	v, err := c.runVersion(ctx, x, row.id)
	if err != nil {
		return nil, err
	}
	if !reg.wf.RunsVersion(v) {
		return nil, nil
	}
	return reg, nil
}

// versionFilter is the SQL that limits runs to the versions this client's
// definitions run, built once at Start from the registered workflows.
type versionFilter struct {
	// pinned are the workflows that do not run version zero
	// (MinVersion > 0).
	pinned []any
	// ranges are (workflow, from, to) for every workflow with a Version.
	ranges []any
	// own are, for every workflow with a Version, the SQL and arguments
	// of ownStepsWhere: (workflow, its step names..., Version).
	own     []string
	ownArgs []any
}

// buildVersionFilter reads the registered definitions. Call with c.mu
// held or before Start returns.
func (c *Client) buildVersionFilter() versionFilter {
	names := make([]string, 0, len(c.wfs))
	for n := range c.wfs {
		names = append(names, n)
	}
	sort.Strings(names)
	var f versionFilter
	for _, n := range names {
		wf := c.wfs[n].wf
		if wf.MinVersion > 0 {
			f.pinned = append(f.pinned, n)
		}
		if wf.Version > 0 {
			f.ranges = append(f.ranges, n, max(wf.MinVersion, 1), wf.Version)
			f.own = append(f.own, "(st.workflow = ? AND st.name NOT IN ("+inList(len(wf.Steps))+
				") AND EXISTS (SELECT 1 FROM {run_versions} rv WHERE rv.run_id = st.run_id AND rv.version >= ?))")
			f.ownArgs = append(f.ownArgs, n)
			for _, st := range wf.Steps {
				f.ownArgs = append(f.ownArgs, st.Name)
			}
			f.ownArgs = append(f.ownArgs, wf.Version)
		}
	}
	return f
}

// ownStepsWhere returns the claim predicate (and its arguments) that
// leaves alone the steps of a versioned workflow that this client's
// definition does not have, in runs of its own version: such a run's
// rows were written by a newer definition (admitted by a newer node), and
// only a worker with that step runs it. In a run older than the
// definition such a step is claimed, to be dropped (alignSteps). The step
// table is aliased st; "" when no workflow has a Version.
//
//ds:def id=sql-client-ownstepswhere-a44nfzbc owner=@khanakia stability=stable
func (c *Client) ownStepsWhere() (string, []any) {
	f := c.verFilter
	if len(f.own) == 0 {
		return "", nil
	}
	return " AND NOT (" + strings.Join(f.own, " OR ") + ")", f.ownArgs
}

// readSteps reads every step row of run id, by step name.
func (c *Client) readSteps(ctx context.Context, tx *sql.Tx, id string) (map[string]stepRow, error) {
	steps := map[string]stepRow{}
	var name, st string
	var data []byte
	err := c.st.each(ctx, tx, "SELECT name, status, out_data FROM {steps} WHERE run_id = ?", []any{id},
		func() error { steps[name] = stepRow{status: st, out: append([]byte(nil), data...)}; return nil }, &name, &st, &data)
	if err != nil {
		return nil, fmt.Errorf("sqlstore: read steps: %w", err)
	}
	return steps, nil
}

// stepsMatch reports whether a run's step rows are exactly reg's steps,
// which they are unless another version's definition admitted the run.
func stepsMatch(reg *registered, steps map[string]stepRow) bool {
	if len(steps) != len(reg.steps) {
		return false
	}
	for name := range steps {
		if _, ok := reg.steps[name]; !ok {
			return false
		}
	}
	return true
}

// allDone reports whether every step row of a run is done: succeeded, or
// cancelled, which in a running run means a newer definition dropped it
// (alignSteps). The run then succeeds. The rows, not the definition
// advancing the run, are the run's steps.
//
//ds:def id=sql-alldone-92z4hnr3 owner=@khanakia stability=stable
func allDone(steps map[string]stepRow) bool {
	for _, s := range steps {
		if s.status != stepSucceeded && s.status != stepCancelled {
			return false
		}
	}
	return len(steps) > 0
}

// parentDone reports whether parent p no longer holds a child back: it
// succeeded, a newer definition dropped it (cancelled), or the run has no
// such step (a newer definition wrote its rows).
func parentDone(steps map[string]stepRow, p string) bool {
	s, ok := steps[p]
	return !ok || s.status == stepSucceeded || s.status == stepCancelled
}

// alignSteps brings the step rows of row to reg's steps when the run is of
// an older version than reg (an older definition admitted it): a pending
// row for each step of reg the run has no row for, and the unfinished rows
// of steps reg does not have marked cancelled, which drops them from the
// run. A dropped row stays, so no definition adds that step again. A row
// a live worker holds is left to finish (an old worker still running
// it); own is the lease token of the caller's claim, whose step is dropped
// even so. Rows of a run of reg's own version stay as they are: a newer
// definition wrote them, and a newer worker aligns them. steps is updated
// in place.
//
//ds:def id=sql-client-alignsteps-ran2cste owner=@khanakia stability=stable
func (c *Client) alignSteps(ctx context.Context, tx *sql.Tx, reg *registered, row *runRow, steps map[string]stepRow, own string) error {
	v, err := c.runVersion(ctx, tx, row.id)
	if err != nil || v >= reg.wf.Version {
		return err
	}
	for _, s := range reg.wf.Steps {
		if _, ok := steps[s.Name]; ok {
			continue
		}
		stepID, err := c.st.newID(IDStep)
		if err != nil {
			return err
		}
		if _, err := c.st.exec(ctx, tx, `INSERT INTO {steps} (id, run_id, run_seq, workflow, name, status, attempts, failures, reclaims,
			due, lease_until, priority, wait_event, wait_key) VALUES (?, ?, ?, ?, ?, ?, 0, 0, 0, 0, 0, ?, '', '')`,
			stepID, row.id, row.seq, row.workflow, s.Name, stepPending, row.priority); err != nil {
			return err
		}
		steps[s.Name] = stepRow{status: stepPending}
	}
	for name, s := range steps {
		if _, ok := reg.steps[name]; ok || s.status == stepSucceeded || s.status == stepCancelled {
			continue
		}
		n, err := c.st.execN(ctx, tx, `UPDATE {steps} SET status = ?, lease_token = NULL WHERE run_id = ? AND name = ?
			AND (status IN (?, ?, ?, ?, ?) OR (status = ? AND (lease_until < ? OR lease_token = ?)))`,
			stepCancelled, row.id, name, stepPending, stepReady, stepSnoozed, stepSleeping, stepWaiting, stepRunning, c.expiredBefore(), own)
		if err != nil {
			return fmt.Errorf("sqlstore: drop a step the definition does not have: %w", err)
		}
		if n > 0 {
			steps[name] = stepRow{status: stepCancelled}
		}
	}
	return nil
}

// advanceOther advances row, whose step rows steps are not reg's steps:
// it aligns them when reg is newer than the run (alignSteps, own as
// there), then ends the run when every row is done, or starts each
// pending step of reg whose parents are done (startReady).
func (c *Client) advanceOther(ctx context.Context, tx *sql.Tx, reg *registered, row *runRow, steps map[string]stepRow, own string, o *txOut) error {
	if err := c.alignSteps(ctx, tx, reg, row, steps, own); err != nil {
		return err
	}
	o.changed = true
	if allDone(steps) {
		return c.succeedRun(ctx, tx, reg, row, steps, o)
	}
	return c.startReady(ctx, tx, reg, row, steps, o)
}

// dropForeign advances row from a step reg does not have (step, held under
// the lease token own, or a wait that reached its deadline): when reg is
// newer than the run the step is dropped and the run goes on with reg's
// steps; otherwise nothing changes and dropped is false, the step being
// a newer definition's to run.
func (c *Client) dropForeign(ctx context.Context, tx *sql.Tx, reg *registered, row *runRow, step, own string, o *txOut) (dropped bool, err error) {
	v, err := c.runVersion(ctx, tx, row.id)
	if err != nil || v >= reg.wf.Version {
		return false, err
	}
	steps, err := c.readSteps(ctx, tx, row.id)
	if err != nil {
		return false, err
	}
	if _, ok := steps[step]; !ok {
		return false, nil
	}
	if err := c.advanceOther(ctx, tx, reg, row, steps, own, o); err != nil {
		return false, err
	}
	return steps[step].status == stepCancelled, nil
}

// versionWhere returns the predicate (and its arguments) that a run whose
// id is the expression runID, of the workflow in the column wfCol, has a
// version this client runs: version zero (no row) for a workflow that
// runs it, or a row within a versioned workflow's range.
func (c *Client) versionWhere(runID, wfCol string) (string, []any) {
	f := c.verFilter
	var b strings.Builder
	b.WriteString("((NOT EXISTS (SELECT 1 FROM {run_versions} rv WHERE rv.run_id = " + runID + ")")
	if len(f.pinned) > 0 {
		b.WriteString(" AND " + wfCol + " NOT IN (" + inList(len(f.pinned)) + ")")
	}
	b.WriteString(")")
	args := append([]any(nil), f.pinned...)
	if n := len(f.ranges) / 3; n > 0 {
		b.WriteString(" OR EXISTS (SELECT 1 FROM {run_versions} rv WHERE rv.run_id = " + runID + " AND (")
		for i := range n {
			if i > 0 {
				b.WriteString(" OR ")
			}
			b.WriteString("(" + wfCol + " = ? AND rv.version BETWEEN ? AND ?)")
		}
		b.WriteString("))")
		args = append(args, f.ranges...)
	}
	b.WriteString(")")
	return b.String(), args
}
