package workflow

import (
	"fmt"
	"maps"
	"slices"

	"github.com/ubgo/workflow/journal"
)

// checkAllOwedMade reports what earlier attempts gave back, or may have, on a path that
// does not give it back again: the run would end as if the effect stood (p.mu
// held). A run below a compensation makes again all it did before, else it would
// end as if it had given back what nobody knows about, and its next generation
// would give it back under another key.
func (p *pass) checkAllOwedMade() error {
	for _, o := range p.run.Owed {
		if p.isMade(o) {
			continue
		}
		if o.Effect == "" {
			return owedError(o, "the code would now end without it")
		}
		return owedError(o, "the code would now end as if "+o.Effect+" stood")
	}
	return nil
}

// isMade reports whether this attempt made an owed call again (p.mu held).
func (p *pass) isMade(o journal.OwedCall) bool {
	if o.Key == journal.FromBody { // the body that did it runs again, unless it is a flow now
		return p.flowCall == "" && p.body.read.Load()
	}
	if o.Request == "" {
		return false
	}
	return p.items[o.Request] || slices.ContainsFunc(slices.Collect(maps.Values(p.recs)), func(r journal.Record) bool { return r.Request == o.Request })
}

func owedError(o journal.OwedCall, what string) error {
	of := "what " + o.Effect + " did"
	if o.Effect == "" {
		of = "something for a run above"
	}
	return fmt.Errorf("%w: %s of attempt %d gave back %s, or may have, and %s: a compensation is made again as it was, or not at all, so fix the code or its input, or start a new run once the provider shows what was given back", journal.ErrUnsettled, o.Key, o.Attempt, of, what)
}

// checkOwed refuses a call that gives something back beside what an earlier attempt
// gave back, or may have, while that is not made again yet: a refund of 85 beside
// one of 90 nobody knows about (p.mu held). asks are the requests it makes.
func (p *pass) checkOwed(key, undoes string, asks ...string) error {
	mine := func(o journal.OwedCall) bool { return o.Effect == "" || o.Effect == undoes }
	left := slices.DeleteFunc(slices.Clone(p.run.Owed), func(o journal.OwedCall) bool {
		return !mine(o) || p.isMade(o) || o.Request != "" && slices.Contains(asks, o.Request)
	})
	if len(left) == 0 {
		return nil
	}
	for _, a := range asks {
		if !slices.ContainsFunc(p.run.Owed, func(o journal.OwedCall) bool { return mine(o) && o.Request == a && a != "" }) {
			p.unmade = true
			return owedError(left[0], key+" now asks for something else")
		}
	}
	return nil
}
