package journal

import "sort"

// ChildRef addresses a child run; its JSON is a workflow.RunRef's.
type ChildRef struct {
	Flow string `json:"flow,omitempty"`
	ID   RunID  `json:"id,omitempty"`
	Key  string `json:"key,omitempty"`
}

// ChildEnd is how one child ended, as it is delivered to its parent:
// workflow.ChildResult reads it. Out is the child's output as it was saved,
// through the host's codec.
type ChildEnd struct {
	Index  int       `json:"Index"`
	Ref    ChildRef  `json:"Ref"`
	Status RunStatus `json:"Status"`
	Out    []byte    `json:"Out,omitempty"`
	Err    string    `json:"Err,omitempty"`
	Code   string    `json:"Code,omitempty"`
	Type   []byte    `json:"Type,omitempty"` // the error as JSON, when its type is registered
	Call   string    `json:"Call,omitempty"` // the key of the child's failed call that ended it, "" for none
	// Definite: a failed child whose failure was a definite no, and that left
	// nothing done behind it.
	Definite bool `json:"Definite,omitempty"`
	// NoEffect: nothing the child or a run below it did stands or may, however
	// it ended: it only read.
	NoEffect bool `json:"NoEffect,omitempty"`
	// What Out is opened with: the child's own key, labels and codec.
	RunKey string            `json:"RunKey,omitempty"`
	Labels map[string]string `json:"Labels,omitempty"`
	Codec  string            `json:"Codec,omitempty"`
	Writer string            `json:"Writer,omitempty"` // the child's version and Go type that wrote Out
}

// GroupEnd is the payload of a group's Done: the counts and every child's
// end, in index order. workflow.GroupResult reads it.
type GroupEnd struct {
	Succeeded int        `json:"Succeeded"`
	Failed    int        `json:"Failed"`
	Cancelled int        `json:"Cancelled"`
	Children  []ChildEnd `json:"Children"`
}

// GroupOf counts ends into a group's Done payload; counts leaves the
// children's outputs out (CountsOnly).
func GroupOf(ends []ChildEnd, counts bool) GroupEnd {
	g := GroupEnd{Children: append([]ChildEnd{}, ends...)}
	sort.Slice(g.Children, func(i, j int) bool { return g.Children[i].Index < g.Children[j].Index })
	for i, e := range g.Children {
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
	return g
}
