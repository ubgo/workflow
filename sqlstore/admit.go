package sqlstore

import (
	"context"
	"database/sql"
	"encoding/json"
	"fmt"

	"github.com/ubgo/workflow"
)

// admit starts the pending runs of reg that its concurrency and rate
// limits allow, highest priority first, then first come first served. A
// workflow with neither policy admits each run with a conditional update,
// so two clients never admit one run twice. A workflow with a policy
// admits under its lock row, so the bucket counts and rate windows a
// decision reads cannot change until it commits, on any node.
func (c *Client) admit(ctx context.Context, reg *registered) error {
	if !hasAdmissionPolicy(reg.wf) {
		return c.admitFree(ctx, reg)
	}
	var out txOut
	var wake int64
	err := c.st.tx(ctx, func(tx *sql.Tx) error {
		out, wake = txOut{}, 0
		var err error
		wake, err = c.admitLocked(ctx, tx, reg, &out)
		return err
	})
	if err != nil {
		return fmt.Errorf("sqlstore: admit %s: %w", reg.wf.Name, err)
	}
	if wake > 0 {
		c.mu.Lock()
		if c.rateWake.IsZero() || unixTime(wake).Before(c.rateWake) {
			c.rateWake = unixTime(wake)
		}
		c.mu.Unlock()
	}
	c.afterTx(ctx, out)
	return nil
}

// admitInline admits row, just inserted pending in tx, in the same
// transaction when nothing can hold it back: a registered workflow with no
// concurrency or rate policy (admitFree would admit it unconditionally).
// One transaction per enqueue then does what an insert followed by an
// admission sweep did in many: the sweep read every pending run of the
// workflow and admitted each in its own transaction, so concurrent
// enqueuers fought over the same rows (Postgres, 100 enqueuers and 100
// workers: 290 jobs/s with the sweep, 700 to 1,400 inline). Other runs are
// left to admit.
//
// SQLite keeps the sweep: it has one writer, so there is no row contention
// to remove, and a longer enqueue transaction holds the write lock longer
// while the other writers back off in busy_timeout sleeps (the same load:
// about 800 jobs/s with the sweep, under 400 inline).
func (c *Client) admitInline(ctx context.Context, tx *sql.Tx, reg *registered, row *runRow, out *txOut) error {
	if c.st.engine == engineSQLite {
		return nil
	}
	if row.status != runPending || reg.stub || hasAdmissionPolicy(reg.wf) {
		return nil
	}
	// A run a pause holds stays pending (runNotPaused); Resume nudges the
	// dispatcher, whose admission pass takes it then.
	n, err := c.st.execN(ctx, tx, "UPDATE {runs} SET status = ?, ver = ver + 1 WHERE id = ? AND status = ? AND "+argNotPaused,
		runActive, row.id, runPending, row.workflow, row.id)
	if err != nil || n == 0 {
		return err
	}
	return c.activate(ctx, tx, reg, row, out)
}

// pendingRuns reads up to WithFetchBatch pending runs of a workflow in
// admission order; more and its arguments narrow a later page (admitView).
func (c *Client) pendingRuns(ctx context.Context, x interface {
	QueryContext(context.Context, string, ...any) (*sql.Rows, error)
	ExecContext(context.Context, string, ...any) (sql.Result, error)
}, wf workflow.Workflow, more string, margs []any) ([]*runRow, error) {
	var rows []*runRow
	var r runRow
	// Only runs of a version this client's definition runs (LO-11): the
	// admission writes the run's steps from that definition.
	vw, vargs := c.versionWhere("r.id", "r.workflow")
	full, fargs := "", fairArgs(wf)
	if fargs != nil {
		full = fullBuckets
	}
	args := append(append(append(append([]any{wf.Name, runPending}, vargs...), fargs...), margs...), c.fetch)
	// Runs a pause holds are not admitted (runNotPaused).
	err := c.st.each(ctx, x, "SELECT "+runCols+" FROM {runs} r WHERE workflow = ? AND status = ? AND "+vw+full+more+" AND "+runNotPaused+" ORDER BY priority DESC, seq LIMIT ?",
		args, func() error { cp := r; rows = append(rows, &cp); return nil }, r.targets()...)
	if err != nil {
		return nil, fmt.Errorf("sqlstore: read pending runs: %w", err)
	}
	return rows, nil
}

func (c *Client) admitFree(ctx context.Context, reg *registered) error {
	rows, err := c.pendingRuns(ctx, c.st.db, reg.wf, "", nil)
	if err != nil {
		return err
	}
	for _, r := range rows {
		var out txOut
		err := c.st.tx(ctx, func(tx *sql.Tx) error {
			out = txOut{}
			n, err := c.st.execN(ctx, tx, "UPDATE {runs} SET status = ?, ver = ver + 1 WHERE id = ? AND status = ?", runActive, r.id, runPending)
			if err != nil || n == 0 {
				return err
			}
			if err := c.evaluateKeys(ctx, tx, reg, r); err != nil {
				return err
			}
			return c.activate(ctx, tx, reg, r, &out)
		})
		if err != nil {
			return fmt.Errorf("sqlstore: admit run %s: %w", r.id, err)
		}
		c.afterTx(ctx, out)
	}
	return nil
}

// admitLocked is admit for a workflow with a concurrency or rate policy,
// inside the transaction that holds its lock row. It returns the earliest
// moment a rate-limited run may start (0: none is waiting on a window).
func (c *Client) admitLocked(ctx context.Context, tx *sql.Tx, reg *registered, out *txOut) (int64, error) {
	wf := reg.wf
	if _, err := c.st.exec(ctx, tx, "UPDATE {locks} SET n = n + 1 WHERE name = ?", lockName(wf.Name)); err != nil {
		return 0, err
	}
	// A workflow with a scoped limit also takes the lock row of each of
	// its scopes, after its own and in name order (scope.go).
	scoped := workflow.ConcurrencyScoped(wf)
	if scoped {
		if err := c.scopeLock(ctx, tx, wf); err != nil {
			return 0, err
		}
	}
	hold := holdWhileRunning(wf)
	view := &admitView{wf: wf}
	pending, keysOf, rejoin, more, err := c.admitPage(ctx, tx, reg, view)
	if err != nil || len(pending) == 0 {
		return 0, err
	}
	now := c.nowNanos()

	// The runs holding a slot, oldest first per bucket. A parked run does
	// not hold a HoldWhileRunning bucket.
	active := map[string][]*runRow{}
	if wf.Concurrency != nil {
		var r runRow
		q := "SELECT " + runCols + " FROM {runs} r WHERE workflow = ? AND status IN (?, ?)"
		if wf.Concurrency.Hold.WhileRunning() {
			q += " AND NOT EXISTS (SELECT 1 FROM {run_holds} h WHERE h.run_id = r.id AND h.parked = 1)"
		}
		err := c.st.each(ctx, tx, q+" ORDER BY seq",
			[]any{wf.Name, runActive, runFailing}, func() error { cp := r; active[r.bucket] = append(active[r.bucket], &cp); return nil },
			r.targets()...)
		if err != nil {
			return 0, fmt.Errorf("sqlstore: read active runs: %w", err)
		}
	}

	// The starts inside each limit's window, per key, oldest first; older
	// ones can never matter again and are deleted.
	windows := make([]map[string][]int64, len(wf.RateLimits))
	for i, rl := range wf.RateLimits {
		cut := now - int64(rl.Per)
		if _, err := c.st.exec(ctx, tx, "DELETE FROM {starts} WHERE workflow = ? AND lim = ? AND started_at <= ?", wf.Name, i, cut); err != nil {
			return 0, err
		}
		windows[i] = map[string][]int64{}
		var key string
		var at int64
		err := c.st.each(ctx, tx, "SELECT rkey, started_at FROM {starts} WHERE workflow = ? AND lim = ? ORDER BY started_at",
			[]any{wf.Name, i}, func() error { windows[i][key] = append(windows[i][key], at); return nil }, &key, &at)
		if err != nil {
			return 0, fmt.Errorf("sqlstore: read rate window: %w", err)
		}
	}

	var wake int64
	var fair *fairPass // the virtual time, read at the first admission of a round-robin run
	// held are the buckets of Concurrency.FIFO whose earlier run waits in
	// this pass: no later run of the bucket may start before it.
	held := map[string]bool{}
	fifo := wf.Concurrency != nil && wf.Concurrency.FIFO
	var limits *limitPass // the ConcurrencyLimits and hold view; nil without either
	if len(wf.ConcurrencyLimits) > 0 || hold {
		if limits, err = c.limitBegin(ctx, tx, wf); err != nil {
			return 0, err
		}
	}
	view.limits = limits
	for page := 1; ; page++ {
		if scoped {
			if err := c.scopeBegin(ctx, tx, limits, wantedKeys(keysOf)); err != nil {
				return 0, err
			}
		}
		for _, r := range pending {
			if rejoin[r.id] {
				if err := c.rejoinOne(ctx, tx, limits, active, r, keysOf[r.id], out); err != nil {
					return 0, err
				}
				continue
			}
			if fifo && held[r.bucket] {
				view.wait(r)
				continue
			}
			var lkeys []string
			if limits != nil {
				if lkeys = keysOf[r.id]; lkeys == nil {
					if lkeys, err = limitKeys(wf, r); err != nil {
						return 0, err
					}
				}
				full := wf.Concurrency != nil && len(active[r.bucket]) >= wf.Concurrency.MaxRuns
				if limits.blocked(r.bucket, full, lkeys) || limits.behind(r, lkeys, nil) {
					limits.hold(r.bucket, lkeys)
					held[r.bucket] = true
					view.wait(r)
					continue
				}
			}
			if conc := wf.Concurrency; conc != nil && len(active[r.bucket]) >= conc.MaxRuns {
				switch conc.Strategy {
				case workflow.ConcurrencyDropNewest, workflow.ConcurrencyCancelNewest:
					if _, err := c.finishRun(ctx, tx, r, runCancelled, "sqlstore: concurrency bucket full ("+string(conc.Strategy)+")", out); err != nil {
						return 0, err
					}
					continue
				case workflow.ConcurrencyCancelInProgress:
					for len(active[r.bucket]) >= conc.MaxRuns {
						oldest := active[r.bucket][0]
						if _, err := c.finishRun(ctx, tx, oldest, runCancelled, "sqlstore: cancelled by a newer run (cancel_in_progress)", out); err != nil {
							return 0, err
						}
						active[r.bucket] = active[r.bucket][1:]
					}
				default: // queue_newest and round_robin wait for room
					held[r.bucket] = true
					view.wait(r)
					continue
				}
			}
			var keys []string
			if err := json.Unmarshal([]byte(r.rateKeys), &keys); err != nil {
				return 0, fmt.Errorf("sqlstore: run %s rate keys: %w", r.id, err)
			}
			if at, ok := rateAllows(wf.RateLimits, windows, keys); !ok {
				if wake == 0 || at < wake {
					wake = at
				}
				held[r.bucket] = true
				if limits != nil {
					limits.hold(r.bucket, lkeys)
				}
				view.wait(r)
				continue
			}
			for i := range wf.RateLimits {
				if _, err := c.st.exec(ctx, tx, "INSERT INTO {starts} (workflow, lim, rkey, started_at) VALUES (?, ?, ?, ?)",
					wf.Name, i, keys[i], now); err != nil {
					return 0, err
				}
				windows[i][keys[i]] = append(windows[i][keys[i]], now)
			}
			if _, err := c.st.exec(ctx, tx, "UPDATE {runs} SET status = ?, ver = ver + 1 WHERE id = ?", runActive, r.id); err != nil {
				return 0, err
			}
			active[r.bucket] = append(active[r.bucket], r)
			if limits != nil {
				if err := c.limitTake(ctx, tx, limits, r, lkeys); err != nil {
					return 0, err
				}
			}
			if hold {
				if err := c.holdStart(ctx, tx, r.id); err != nil {
					return 0, err
				}
			}
			if roundRobin(wf) {
				if fair == nil {
					if fair, err = c.fairBegin(ctx, tx, wf.Name); err != nil {
						return 0, err
					}
				}
				if err := c.fairAssign(ctx, tx, fair, reg, r); err != nil {
					return 0, err
				}
			}
			if err := c.activate(ctx, tx, reg, r, out); err != nil {
				return 0, err
			}
		}
		if !more || page == view.maxPages() {
			return wake, nil
		}
		if pending, keysOf, rejoin, more, err = c.admitPage(ctx, tx, reg, view); err != nil {
			return 0, err
		}
	}
}

// admitPage reads the next page of the pass (admitView): the waiting runs
// of reg with their keys evaluated, and, for a workflow whose slots are
// held only while a step runs, the parked runs whose next step is ready.
// These rejoin at their original place (priority, then seq) and need only
// their HoldWhileRunning keys (hold.go). keysOf holds each run's key value
// under every limit, evaluated once per pass, when a limit is scoped: the
// waiting runs' rows are brought in line with them, so the other
// workflows' passes see where they wait.
func (c *Client) admitPage(ctx context.Context, tx *sql.Tx, reg *registered, view *admitView) (runs []*runRow, keysOf map[string][]string, rejoin map[string]bool, more bool, err error) {
	wf := reg.wf
	scoped := workflow.ConcurrencyScoped(wf)
	where, args := view.where(false)
	pending, err := c.pendingRuns(ctx, tx, wf, where, args)
	if err != nil {
		return nil, nil, nil, false, err
	}
	var parked []*runRow
	if holdWhileRunning(wf) {
		where, args = view.where(true)
		if parked, err = c.rejoinRuns(ctx, tx, wf, where, args); err != nil {
			return nil, nil, nil, false, err
		}
	}
	rejoin, keysOf = map[string]bool{}, map[string][]string{}
	for _, r := range parked {
		rejoin[r.id] = true
	}
	if runs, more = view.next(pending, parked, c.fetch); len(runs) == 0 {
		return nil, nil, nil, false, nil
	}
	var waiting []string
	for _, r := range runs {
		if rejoin[r.id] {
			if scoped {
				if keysOf[r.id], err = c.storedLimitKeys(ctx, tx, wf, r.id); err != nil {
					return nil, nil, nil, false, err
				}
			}
			continue
		}
		if err := c.evaluateKeys(ctx, tx, reg, r); err != nil {
			return nil, nil, nil, false, err
		}
		if scoped {
			if keysOf[r.id], err = limitKeys(wf, r); err != nil {
				return nil, nil, nil, false, err
			}
			waiting = append(waiting, r.id)
		}
	}
	if scoped {
		err = c.scopeSync(ctx, tx, wf, waiting, keysOf)
	}
	return runs, keysOf, rejoin, more, err
}

// wantedKeys are the key values a page's runs ask for, by limit.
func wantedKeys(keysOf map[string][]string) map[int]map[string]bool {
	wanted := map[int]map[string]bool{}
	for _, keys := range keysOf {
		for i, k := range keys {
			if wanted[i] == nil {
				wanted[i] = map[string]bool{}
			}
			wanted[i][k] = true
		}
	}
	return wanted
}

// rateAllows reports whether every limit has room for a start with keys
// now; when not, it returns when the last of them frees (every limit must
// allow, so the start waits for the latest).
func rateAllows(limits []workflow.RateLimit, windows []map[string][]int64, keys []string) (int64, bool) {
	var at int64
	ok := true
	for i, rl := range limits {
		starts := windows[i][keys[i]]
		if len(starts) >= rl.Limit {
			ok = false
			if free := starts[len(starts)-rl.Limit] + int64(rl.Per); free > at {
				at = free
			}
		}
	}
	return at, ok
}

// rejoinOne is admitLocked's step for a parked run r whose next step is
// ready: it unparks r when every HoldWhileRunning key of r has room and no
// earlier waiting run holds one of them, else it holds those keys against
// the runs behind it. Its HoldWholeRun keys are still its own, so they are
// neither checked nor held. Rate limits are not counted again: a rejoin is
// not a start. keys are r's stored key values when the pass read them
// already (nil: read here). Under a scoped limit a waiting run of another
// workflow ahead of r on a key it needs holds it back too (behind).
//
//ds:def id=sql-client-rejoinone-z4h8ps6w owner=@khanakia stability=stable
func (c *Client) rejoinOne(ctx context.Context, tx *sql.Tx, lp *limitPass, active map[string][]*runRow, r *runRow, keys []string, out *txOut) error {
	wf := lp.wf
	if keys == nil {
		var err error
		if keys, err = c.storedLimitKeys(ctx, tx, wf, r.id); err != nil {
			return err
		}
	}
	need := func(limit int) bool { return holdOf(wf, limit).WhileRunning() }
	full := wf.Concurrency != nil && len(active[r.bucket]) >= wf.Concurrency.MaxRuns
	if lp.blockedNeed(r.bucket, full, keys, need) || lp.behind(r, keys, need) {
		lp.holdNeed(r.bucket, keys, need)
		return nil
	}
	ok, err := c.unpark(ctx, tx, r.id)
	if err != nil || !ok {
		return err
	}
	if wf.Concurrency != nil && need(-1) {
		active[r.bucket] = append(active[r.bucket], r)
	}
	for i, k := range keys {
		if need(i) {
			lp.count[limitBucket{lim: i, key: k}]++
		}
	}
	out.changed = true // its ready step is claimable again
	return nil
}
