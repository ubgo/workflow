// Package seal holds the two values that only packages of this module can
// make: the Token that seals workflow.Host, and the Origin that marks a
// start the library made itself. It is internal, so no program outside the
// module can name either type, which is the whole point.
package seal

// Token is the parameter of workflow.Host's sealing method. A type outside
// this module cannot name it, so it cannot implement Host, and Host may
// gain methods without breaking anyone.
type Token struct{}

// Origin says who built a start. The zero value is any outside caller; only
// this module can build another one, so a host trusts the Origin and never
// the shape of a key.
type Origin struct{ library, dry bool }

// Library marks a start whose key the library made (a child run, a start
// made inside a call), dry when the run that makes it is a rehearsal.
func Library(dry bool) Origin { return Origin{library: true, dry: dry} }

// FromLibrary reports whether the library made the start's key.
func (o Origin) FromLibrary() bool { return o.library }

// Dry reports whether the start belongs to a rehearsal.
func (o Origin) Dry() bool { return o.dry }
