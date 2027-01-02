// Package seal holds the values that only packages of this module can make:
// the Token that seals workflow.Host, the Origin that marks a start the
// library made itself, and the Probe through which workflowtest watches a
// pass. It is internal, so no program outside the module can name them, which
// is the whole point.
package seal

import "context"

// Token is the parameter of workflow.Host's sealing method. A type outside
// this module cannot name it, so it cannot implement Host, and Host may
// gain methods without breaking anyone.
type Token struct{}

// Origin says who built a start. The zero value is any outside caller; only
// this module can build another one, so a host trusts the Origin and never
// the shape of a key.
type Origin struct {
	library, dry bool
	by           string // the run whose call or body makes the start
	run          string // the id the run gets, "" for a new one
}

// Library marks a start whose key the library made (a child run, a start
// made inside a call), dry when the run that makes it is a rehearsal.
func Library(dry bool) Origin { return Origin{library: true, dry: dry} }

// By is o with the run whose call's action, or whose body, makes the start.
func (o Origin) By(run string) Origin { o.by = run; return o }

// MadeBy is that run, "" for none.
func (o Origin) MadeBy() string { return o.by }

// As is o with the id of the run the start makes. A start made again with the
// same id finds that run, whatever its key names by then.
func (o Origin) As(run string) Origin { o.run = run; return o }

// Run is that id, "" for a new one.
func (o Origin) Run() string { return o.run }

// FromLibrary reports whether the library made the start's key.
func (o Origin) FromLibrary() bool { return o.library }

// Dry reports whether the start belongs to a rehearsal.
func (o Origin) Dry() bool { return o.dry }

// Probe watches a pass for workflowtest.Check.
type Probe struct {
	// Lossy is told of a call whose result is not the same after its saved
	// bytes were decoded: the first field that differs, what the action
	// returned, and what the flow gets.
	Lossy func(key, field string, live, saved any)
	// LossyInput is told of a Do whose action gets another input than the flow
	// gave, since it is decoded from its JSON.
	LossyInput func(id, field string, live, decoded any)
	// Unregistered is told of an error the flow asks a failed call for, which
	// no saved code stands for: the answer is no on every pass.
	Unregistered func(key, target string)
	// Goroutine is told of a saved call from a goroutine that may not make it:
	// one the pass did not start, or a branch with its parent's Ctx.
	Goroutine func()
}

type probeKey struct{}

// WithProbe returns a context whose passes report to p.
func WithProbe(ctx context.Context, p *Probe) context.Context {
	return context.WithValue(ctx, probeKey{}, p)
}

// ProbeOf is the context's probe, nil outside a test.
func ProbeOf(ctx context.Context) *Probe {
	p, _ := ctx.Value(probeKey{}).(*Probe)
	return p
}
