package journal

import (
	"cmp"
	"slices"
)

// ChildRef addresses a child run; its JSON is a workflow.RunRef's.
type ChildRef struct {
	Flow string `json:"flow,omitempty"` // the name of the child's flow
	ID   RunID  `json:"id,omitempty"`   // "" when no run was made
	Key  string `json:"key,omitempty"`  // the child's run key
}

// ChildEnd is how one child ended, as it is delivered to its parent:
// workflow.ChildResult reads it. Out is the child's output as it was saved,
// through the host's codec.
type ChildEnd struct {
	Index  int       `json:"Index"`          // the child's place in the Spawn's list; 0 for a Call
	Ref    ChildRef  `json:"Ref"`            // which run it is
	Status RunStatus `json:"Status"`         // done, failed or cancelled; failed too when it never started
	Out    []byte    `json:"Out,omitempty"`  // when done
	Err    string    `json:"Err,omitempty"`  // why it did not end done
	Code   string    `json:"Code,omitempty"` // the codes of that error, joined with "+"
	Type   []byte    `json:"Type,omitempty"` // the error as JSON, when its type is registered
	Call   string    `json:"Call,omitempty"` // the key of the child's failed call that ended it, "" for none
	// Definite: the child ended without a result, on a definite no or before
	// its body began, and left nothing done behind it.
	Definite bool `json:"Definite,omitempty"`
	// NoEffect: nothing the child or a run below it did stands or may, however
	// it ended: it only read, or all that it asked for was refused.
	NoEffect bool `json:"NoEffect,omitempty"`
	// NothingLeft: nothing the child did stands or may, or all of that was given
	// back. A parent believes the code "permanent" in Code only with this, NoEffect or
	// Definite: without one of them nobody said what the child left.
	NothingLeft bool `json:"NothingLeft,omitempty"`
	// Untold names a few of the things that the child, or a run below it, left and that a
	// compensation of the call does not speak for: a done child tells its result, and not
	// that it could not give something back. Empty: there is none.
	Untold []string `json:"Untold,omitempty"`
	// UntoldMore is how many such things there are, at least, beside those that Untold names.
	UntoldMore int `json:"UntoldMore,omitempty"`
	// Left says of what is left, when something is, whether it may have been given back.
	// Empty beside that: an older version sent the end, and nobody knows.
	Left LeftState `json:"Left,omitempty"`
	// What Out is opened with: the child's own key, labels and codec.
	RunKey string            `json:"RunKey,omitempty"`
	Labels map[string]string `json:"Labels,omitempty"` // left out, like Out, with CountsOnly
	Codec  string            `json:"Codec,omitempty"`  // the name of the codec that wrote Out
	Writer string            `json:"Writer,omitempty"` // the child's version and Go type that wrote Out
}

// LeftState is what a run tells at its end of the things that it left, beside which ones
// those are (ChildEnd.Left).
type LeftState string

const (
	LeftStands  LeftState = "stands"  // all of it stands, as far as the run knows
	LeftSome    LeftState = "some"    // something stands, and nobody knows of something else whether it was done
	LeftUnknown LeftState = "unknown" // nobody knows of any of it whether it was done, and nothing was made to give it back
	LeftPart    LeftState = "part"    // something stands, and something else was given back or may have been
	LeftDoubt   LeftState = "doubt"   // it may all have been given back
)

// leftFold joins what is known of several things that were left into one LeftState.
type leftFold struct {
	stands  bool // one stands
	unknown bool // nobody knows of one whether it was done
	doubt   bool // one may have been given back
	back    bool // one was, so it is not left
}

// add takes the state of one thing that is left. What is not known is a doubt.
func (f *leftFold) add(s LeftState) {
	switch s {
	case LeftStands:
		f.stands = true
	case LeftSome:
		f.stands, f.unknown = true, true
	case LeftUnknown:
		f.unknown = true
	case LeftPart:
		f.stands, f.doubt = true, true
	default:
		f.doubt = true
	}
}

// state is "" when nothing is left.
func (f leftFold) state() LeftState {
	switch {
	case f.stands && (f.doubt || f.back):
		return LeftPart
	case f.doubt:
		return LeftDoubt
	case f.stands && f.unknown:
		return LeftSome
	case f.stands:
		return LeftStands
	case f.unknown:
		return LeftUnknown
	}
	return ""
}

// GroupEnd is the payload of a group's Done: the counts and every child's
// end, in index order. workflow.GroupResult reads it.
type GroupEnd struct {
	Succeeded int        `json:"Succeeded"` // how many ended done
	Failed    int        `json:"Failed"`    // how many failed, or never started
	Cancelled int        `json:"Cancelled"` // how many were cancelled
	Children  []ChildEnd `json:"Children"`  // one for each item, by Index
	// NothingLeft: each of them left nothing (ChildEnd.NothingLeft, NoEffect or Definite).
	NothingLeft bool `json:"NothingLeft,omitempty"`
	// Untold names a few of all the things that are Untold in their ends.
	Untold []string `json:"Untold,omitempty"`
	// UntoldMore is how many such things there are, at least, beside those that Untold names.
	UntoldMore int `json:"UntoldMore,omitempty"`
	// Left is the same of all of them together.
	Left LeftState `json:"Left,omitempty"`
}

// GroupOf counts ends into a group's Done payload; counts leaves the
// children's outputs out (CountsOnly).
func GroupOf(ends []ChildEnd, counts bool) GroupEnd {
	g := GroupEnd{Children: append([]ChildEnd{}, ends...)}
	slices.SortFunc(g.Children, func(a, b ChildEnd) int { return cmp.Compare(a.Index, b.Index) })
	g.NothingLeft = true
	var left leftFold
	for i, e := range g.Children {
		switch {
		case e.NoEffect || e.Definite:
		case e.NothingLeft:
			left.back = true
		default:
			g.NothingLeft = false
			left.add(e.Left)
		}
		some := min(len(e.Untold), mostLeft-len(g.Untold))
		g.Untold = append(g.Untold, e.Untold[:some]...)
		g.UntoldMore += len(e.Untold) - some + e.UntoldMore
		switch e.Status {
		case RunDone:
			g.Succeeded++
		case RunCancelled:
			g.Cancelled++
		default:
			g.Failed++
		}
		if counts {
			g.Children[i].Out, g.Children[i].Labels = nil, nil
		}
	}
	g.Left = left.state()
	return g
}

// EmptyGroup is the delivery that ends the group of a Spawn of no items, whose call is at
// that address, at once. A host sends it in place of starting children.
func EmptyGroup(at Address) Record {
	return Record{ID: at.GroupSignal(), Output: mustJSON(GroupOf(nil, false)), DeliveryID: at.DoneDelivery()}
}
