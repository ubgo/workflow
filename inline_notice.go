package workflow

import (
	"github.com/ubgo/workflow/journal"
)

// The notices of RunInline (design 6.2.2, rule 4). They are built from what
// the store answered, never from what a pass asked for or a later read, and
// told once no lease is held, so an Observer that panics changes no run: its
// panic is raised after every notice has reached every Observer.

// observe is the run's Observers as one, or nil: each gets every notice, its
// own copy, and the first panic is raised after the last.
func (r *inlineRun) observe() Observer {
	if len(r.observers) == 0 {
		return nil
	}
	return func(o Observed) { r.notifyAll([]Observed{o}) }
}

func (r *inlineRun) emit(o Observed) { r.notifyAll([]Observed{o}) }

// notifyAll hands each notice to each Observer, then raises the first panic.
func (r *inlineRun) notifyAll(ns []Observed) {
	var first any
	for _, o := range ns {
		for _, f := range r.observers { // each its own copy, so one cannot change what the next sees
			c := o
			c.Record = cloneRecord(o.Record)
			if v := panicIn(func() { f(c) }); v != nil && first == nil {
				first = v
			}
		}
	}
	if first != nil {
		panic(first)
	}
}

// panicIn runs fn and answers what it panicked with, nil when it did not.
func panicIn(fn func()) (v any) {
	defer func() { v = recover() }()
	fn()
	return nil
}

// notifyChanges tells of the runs a write changed that no pass speaks for.
func (r *inlineRun) notifyChanges(changes []journal.Change) {
	r.notifyAll(changeNotices(changes, "", r.codes))
}

// changeNotices are one notice for each change but own's.
func changeNotices(changes []journal.Change, own RunID, codes *ErrorCodes) []Observed {
	var out []Observed
	for _, c := range changes {
		if c.Run != own {
			out = append(out, withError(Observed{
				Run:        c.Run,
				Flow:       c.Flow,
				Version:    c.Version,
				Instance:   c.Instance,
				Generation: c.Generation,
				Attempt:    c.Attempt,
				Status:     c.Status,
			}, c.Err, codes))
		}
	}
	return out
}

// withError sets a notice's error in its saved form, which never quotes a
// payload, with its call and codes.
func withError(o Observed, saved *journal.SavedError, codes *ErrorCodes) Observed {
	o.Err = errorFromSaved(codes, o.Status, saved)
	o.Call, o.Code = callAndCode(codes, o.Err)
	return o
}

// passNotice is what the notices of one pass are built from.
type passNotice struct {
	d       Definition
	run     RunID
	at      journal.Begun // as the pass began it
	pass    string        // the pass's own id, on every notice it sends
	started bool          // the running notice was due: an end must follow
	changes []journal.Change
	left    journal.PassLeft
	asked   RunStatus // with left settled: used only when a store answers no change of the run
	saved   *journal.SavedError
}

// withStatus is a notice of the pass with a status.
func (t *passNotice) withStatus(s RunStatus, saved *journal.SavedError, codes *ErrorCodes) Observed {
	return withError(Observed{
		Run:        t.run,
		Pass:       t.pass,
		Flow:       t.d.Name(),
		Version:    t.d.Version(),
		Instance:   t.at.Instance,
		Generation: t.at.Generation,
		Attempt:    t.at.Attempt,
		Status:     s,
	}, saved, codes)
}

// notices are the pass's end, after its continued notice when it continued as
// new, then every other run its write changed. The end has the status the
// store wrote; a give-back that ended a run asked to cancel is such an end too.
func (t *passNotice) notices(codes *ErrorCodes) []Observed {
	var out []Observed
	c, wrote := journal.ChangeOf(t.changes, t.run)
	switch {
	case !t.started:
	case wrote && (t.left == journal.PassSettled || c.Status == StatusCancelled):
		end := t.withStatus(c.Status, c.Err, codes)
		if c.Next != "" {
			going := t.withStatus(journal.RunContinued, nil, codes)
			going.Next = c.Next
			out = append(out, going)
			end.Instance, end.Generation = c.Next, c.Generation+1
		}
		end.Left = journal.PassSettled
		out = append(out, end)
	case t.left == journal.PassSettled:
		end := t.withStatus(t.asked, t.saved, codes)
		end.Left = t.left
		out = append(out, end)
	default:
		out = append(out, Observed{
			Run:        t.run,
			Pass:       t.pass,
			Flow:       t.d.Name(),
			Version:    t.d.Version(),
			Instance:   t.at.Instance,
			Generation: t.at.Generation,
			Attempt:    t.at.Attempt,
			Left:       t.left,
		})
	}
	return append(out, changeNotices(t.changes, t.run, codes)...)
}
