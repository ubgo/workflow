package admin

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"slices"
	"strings"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/engine/backend"
	"github.com/ubgo/workflow/engine/history"
	"github.com/ubgo/workflow/journal"
)

// MaxPast bounds the ended attempts and generations a run detail shows.
const MaxPast = 20

// CallPage is the page of a run's calls a detail shows: From is the index
// of the first call (in the order they were saved), Limit how many;
// 0: DefaultLimit, at most MaxLimit.
type CallPage struct {
	From  int // the first call, counted from 0
	Limit int // 0: DefaultLimit; at most MaxLimit
}

// Run reads one run with the first page of its calls, when the backend can
// show them, the advice for a changed or failed run, who holds the full limit a
// queued run waits for, the signals a waiting run waits for, and the running calls a
// cancel waits for.
func (a *Admin) Run(ctx context.Context, id workflow.RunID) (RunDetail, error) {
	return a.RunWith(ctx, id, CallPage{})
}

// RunWith is Run with a page of the run's calls. RunDetail.CallsTotal is
// how many it has and CallsNext the From of the next page, 0 when none. A
// later page (From > 0) carries the run and that page of calls only: no
// children, past attempts, events, advice, limit, cancel wait or signal waits.
func (a *Admin) RunWith(ctx context.Context, id workflow.RunID, page CallPage) (RunDetail, error) {
	if page.From < 0 {
		return RunDetail{}, fmt.Errorf("%w: a call page starts at 0 or later", workflow.ErrMisuse)
	}
	if id == "" {
		return RunDetail{}, fmt.Errorf("%w: a run id is needed", workflow.ErrMisuse)
	}
	ref := workflow.RunRef{ID: id}
	row, err := a.eng.Get(ctx, ref)
	if err != nil {
		return RunDetail{}, err
	}
	d := RunDetail{Run: a.runOf(row)}
	if row.Parent != nil {
		stranger, err := a.isStranger(ctx, row)
		if err != nil {
			return RunDetail{}, err
		}
		if stranger {
			d.Parent = ""
		}
	}
	if row.Status == workflow.StatusFailed && row.Err != nil {
		d.failed = row.Err.Call
	}
	if ok, _ := a.Supports(OpCalls); ok {
		v, err := history.Read(ctx, a.eng.Backend(), ref)
		if err != nil {
			return RunDetail{}, err
		}
		a.history(&d, v, page, a.undid(ctx, v))
	}
	if page.From > 0 {
		return d, nil // a later page carries the row and its calls only
	}
	d.Waits = signalWaits(row)
	if d.CancelWait, err = a.cancelWait(ctx, row, d.History, d.running); err != nil {
		return RunDetail{}, err
	}
	if d.Limit, err = a.limitWait(ctx, row); err != nil {
		return RunDetail{}, err
	}
	if row.Status == workflow.StatusChanged || row.Status == workflow.StatusFailed {
		vs, err := a.eng.Versions(ctx)
		if err != nil {
			return RunDetail{}, err
		}
		if len(d.undos) > 0 { // what came of them is for the library to say
			_, d.fromStart = a.eng.PlanReset(ctx, ref, journal.ResetRequest{From: journal.FromStart})
			d.notBack = a.notBack(ctx, d)
		}
		d.Advice = adviceFor(d, vs, a.Features())
		if row.Status == workflow.StatusChanged {
			if child, ok := a.changedChild(ctx, d.Children); ok {
				d.Advice.Steps = append([]Step{childAdvice(child, d.unsettled())}, d.Advice.Steps...)
			}
		}
	}
	return d, nil
}

// What the library says of a call that a refund was to give back, %s, from the least to the
// most.
const (
	nobodyKnows = "and all the same nobody knows whether all of %s is back"
	stillRuns   = "but %s still runs, and what it does from then on is not given back"
	someStands  = "but it did not give back all of %s: some of it stands, or may"
)

// notBack are the calls that a refund of the run gave back, by the run's own word, and of
// which the library says something else. All of them, when the history cannot be read whole.
func (a *Admin) notBack(ctx context.Context, d RunDetail) map[string]string {
	out := map[string]string{}
	err := journal.Standings(a.reader(ctx), d.ID, func(x journal.Standing) error {
		for _, r := range d.undos {
			was := out[r.Compensates]
			switch {
			case x.Word == journal.UndoneDone || !d.isOf(x, r.Compensates):
			case x.Live && was != someStands:
				out[r.Compensates] = stillRuns
			case x.Word == "" && !x.Live && !x.Gone:
				out[r.Compensates] = someStands
			case was == "":
				out[r.Compensates] = nobodyKnows
			}
		}
		return nil
	})
	if err != nil {
		for _, r := range d.undos {
			out[r.Compensates] = nobodyKnows
		}
	}
	return out
}

// isOf reports whether the call of the run's newest attempt did x, by itself or by a run below.
func (d RunDetail) isOf(x journal.Standing, call string) bool {
	if x.Path == "" {
		return x.Generation == d.Generation && x.Attempt == d.Attempt && x.Record.Key == call
	}
	path := strings.TrimPrefix(x.Path, fmt.Sprintf("g%d/", d.Generation))
	return path == call || strings.HasPrefix(path, call+"/")
}

// isStranger reports whether the run that has the id of row's parent now is a later one, as
// one may be once the parent is gone. A parent that is only gone is no stranger.
func (a *Admin) isStranger(ctx context.Context, row backend.RunRow) (bool, error) {
	up, err := a.eng.Get(ctx, workflow.RunRef{ID: row.Parent.Run})
	if errors.Is(err, workflow.ErrNotFound) {
		return false, nil
	}
	if err != nil {
		return false, err
	}
	if at, ok := journal.ParseAddress(row.Parent.Address); !ok || at.Instance == up.Instance {
		return false, nil
	}
	if ok, _ := a.Supports(OpCalls); !ok {
		return false, nil
	}
	_, err = journal.View{Run: row.ID, Parent: row.Parent}.Above(func(id journal.RunID) (journal.View, error) { // an earlier generation of it may have called
		return history.Read(ctx, a.eng.Backend(), workflow.RunRef{ID: id})
	})
	if errors.Is(err, workflow.ErrNotFound) {
		return true, nil
	}
	return false, err
}

// maxChildLookups bounds how many children Run reads to find a changed one.
const maxChildLookups = 50

// changedChild is a child of the run that stopped as changed, if any.
func (a *Admin) changedChild(ctx context.Context, cs []Child) (workflow.RunID, bool) {
	for i, c := range cs {
		if i == maxChildLookups {
			break
		}
		row, err := a.eng.Get(ctx, workflow.RunRef{ID: c.Run})
		if err == nil && row.Status == workflow.StatusChanged {
			return c.Run, true
		}
	}
	return "", false
}

// undid are the calls of the run that gave something back, or may have. By its own answer a
// refund that was refused did not. Standings may say that it did all the same, when an older
// attempt had the money back by code without the link: a reset of a stopped run asks that too.
func (a *Admin) undid(ctx context.Context, v journal.View) map[journal.CallPlace]bool {
	out := v.MayHaveUndone()
	isRefused := func(r journal.Record) bool { return r.Compensates != "" && r.Declined() }
	if !v.Status.Stopped() || !slices.ContainsFunc(v.Records, isRefused) {
		return out
	}
	err := journal.Standings(a.reader(ctx), v.Run, func(x journal.Standing) error {
		if x.By != "" {
			out[x.ByCall] = true
		}
		return nil
	})
	if err != nil { // nobody can say, so each of them may have
		for _, r := range v.Records {
			if isRefused(r) {
				out[journal.CallPlace{Run: v.Run, Generation: v.Generation, Attempt: v.Attempt, Key: r.Key}] = true
			}
		}
	}
	return out
}

// reader reads the history of any run.
func (a *Admin) reader(ctx context.Context) journal.ReadRun {
	return func(id journal.RunID) (journal.View, error) {
		return history.Read(ctx, a.eng.Backend(), workflow.RunRef{ID: id})
	}
}

// history fills a run's calls, attempts and children from its view. undid are the calls that
// gave something back, or may have.
func (a *Admin) history(d *RunDetail, v journal.View, page CallPage, undid map[journal.CallPlace]bool) {
	d.History = true
	d.Job = !slices.ContainsFunc(v.Records, journal.Record.RunsOrWaits)
	d.UndoBegan = v.UndoBegan()
	_, d.undone = v.UndoHolds()
	d.BodyUnknown = d.Job && v.Status.Stopped() && v.BodyEnd == journal.BodyUnknown
	recs := slices.Clone(v.Records)
	slices.SortStableFunc(recs, func(x, y journal.Record) int { return cmp.Compare(x.Seq, y.Seq) })
	d.CallsTotal = len(recs)
	for _, r := range recs {
		if inFlight(r) {
			d.running = append(d.running, r.Key)
		}
		if undid[journal.CallPlace{Run: v.Run, Generation: v.Generation, Attempt: v.Attempt, Key: r.Key}] {
			d.undos = append(d.undos, r)
			d.failedLater = false
		}
		if d.failed != "" && r.Key == d.failed {
			d.failedLater = !slices.ContainsFunc(d.undos, func(u journal.Record) bool { return u.Status != journal.StatusDone })
		}
	}
	from := min(page.From, len(recs))
	to := min(from+limitOf(page.Limit), len(recs))
	d.CallsFrom = from
	if to < len(recs) {
		d.CallsNext = to
	}
	for _, r := range recs[from:to] {
		d.Calls = append(d.Calls, a.callOf(r, v.Inputs[r.Key]))
	}
	if page.From > 0 {
		return
	}
	for _, r := range v.Untaken() {
		d.Untaken = append(d.Untaken, r.Key)
	}
	for _, at := range v.Attempts {
		d.Attempts = append(d.Attempts, Attempt{N: at.N, From: at.From, Status: at.Status, Ended: at.Ended})
	}
	d.ChildrenTotal = len(v.Children)
	for _, c := range v.Children[:min(len(v.Children), MaxLimit)] {
		d.Children = append(d.Children, Child{Run: c.Run, Record: c.Record, Detached: c.Detached})
	}
	// The newest MaxPast attempts and generations, each with its first
	// DefaultLimit calls.
	d.PastTotal = len(v.Past)
	for _, s := range v.Past[max(0, len(v.Past)-MaxPast):] {
		p := Past{Attempt: s.Attempt, Generation: s.Generation, Continued: s.Continued, Pruned: s.Pruned != nil,
			Calls: []Call{}, CallsTotal: len(s.Records)}
		for _, r := range s.Records[:min(len(s.Records), DefaultLimit)] {
			p.Calls = append(p.Calls, a.callOf(r, nil))
		}
		d.Past = append(d.Past, p)
	}
	// The newest DefaultLimit events.
	d.EventsTotal = len(v.Page)
	for _, r := range v.Page[max(0, len(v.Page)-DefaultLimit):] {
		d.Events = append(d.Events, a.callOf(r, nil))
	}
	if a.opt.payloads {
		d.Input = payload(v.StartInput)
	}
}
