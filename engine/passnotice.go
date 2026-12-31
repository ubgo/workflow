package engine

import (
	"github.com/ubgo/workflow/journal"
)

// changed tells the observers of a status settled before any pass started (a
// timeout found first, a refused admission): a status change, not a pass end.
func (p *pass) changed(o journal.Observed) {
	if o.Left == journal.PassSettled {
		o = p.fill(o)
		o.Left, o.Pass = "", "" // no pass ran: the notice is from none
		p.e.notice(o)
	}
	p.others()
}

// others tells the observers of the other runs the pass's settle changed, and
// then the log what the settle left to say (after).
func (p *pass) others() {
	p.e.noticeChanges(p.then, p.id)
	p.then = nil
	if p.after != nil {
		p.after()
		p.after = nil
	}
}

// gaveBack tells what a write that gave the run back changed. The run itself
// being due again is no news: the pass's end says so, or no pass had started.
// That it ended cancelled instead is.
func (p *pass) gaveBack(cs []journal.Change) {
	own := p.id
	if c, ok := journal.ChangeOf(cs, p.id); ok && c.Status == journal.RunCancelled {
		own = ""
	}
	p.e.noticeChanges(cs, own)
}

// emit tells the observers about the run. A panic in an observer is logged
// and goes no further: the worker lives on.
func (p *pass) emit(o journal.Observed) {
	p.e.notice(p.fill(o))
}

// notify tells the observers about the run and lets a panic through, for
// holding to give the run back.
func (p *pass) notify(o journal.Observed) {
	if f := p.e.observer(); f != nil {
		p.call(f, o)
	}
}

func (p *pass) call(f func(journal.Observed), o journal.Observed) {
	f(p.fill(o))
}

// fill names the run, the attempt and this pass on a notice of the pass.
func (p *pass) fill(o journal.Observed) journal.Observed {
	o.Run, o.Pass, o.Flow, o.Version, o.Attempt = p.id, p.pid, p.c.Row.Flow, p.c.Body, p.c.Begun.Attempt
	if o.Instance == "" { // a continue's end names the new generation
		o.Instance, o.Generation = p.c.Begun.Instance, p.c.Begun.Generation
	}
	return o
}
