package journal

import (
	"fmt"
	"slices"
	"strconv"
	"strings"
	"time"
)

// ResetPlan is what a reset of one run would do, read from its history and
// changing nothing: the preview an operator sees, and what a store acts on.
type ResetPlan struct {
	Requested string // the point asked for
	From      string // the point used: earlier when a finished compensation would go to history
	Why       string // why From moved; "" when it did not
	Attempt   int    // the attempt the reset starts
	// Again are the calls that run again, in the order they were made. The
	// new attempt may make others the old one never reached.
	Again []PlannedCall
	// Kept are the keys of the calls that stay.
	Kept []string
	// Unsafe are kept effects whose compensation goes to history (only with
	// KeepCompensated), by key, with the compensating calls.
	Unsafe map[string][]string
	// Unknown are calls of older attempts whose outcome nobody knows and that
	// no later attempt reached.
	Unknown []string
	// Raises are the identities whose decline count the reset raises.
	Raises []string

	fromSeq int64
}

// PlannedCall is one call a reset runs again.
type PlannedCall struct {
	Key    string
	Kind   Kind
	Action string
	// NewKey is the key the call sends if its input is unchanged ("" where it
	// sends none); a Call's or Spawn's is its children's to show.
	NewKey string
	// DependsOn are the calls before it that run again too: NewKey holds only
	// if its input does not change with them. Empty: the key holds.
	DependsOn []string
	Status    Status
	Unknown   bool // it may have happened
	Ended     time.Time
	// NoKey says a finished or unknown effect is sent again with nothing to
	// dedupe it: an action that does not declare Keyed, or a Run that does
	// not declare ReadOnly.
	NoKey bool
	// CompensatedBy are the calls that undid this one.
	CompensatedBy []string
	// EqualTo are the other calls with the same id and input: a reset that
	// changes how many are made moves a key or a decline between them.
	EqualTo []string
	// Children are the children the call starts again.
	Children []ChildLink
	// Signal is the kept signal a wait would take now.
	Signal string
}

// PlanReset works out a reset of the run v shows. It refuses what the reset
// would refuse, and changes nothing.
func PlanReset(v View, req ResetRequest) (ResetPlan, error) {
	p := ResetPlan{Requested: req.From, From: req.From, Attempt: v.Attempt + 1}
	var calls []Record
	byKey := map[string]Record{}
	job := true
	for _, r := range v.Records {
		if r.Kind == KindSignal {
			continue
		}
		calls = append(calls, r)
		byKey[r.Key] = r
		job = job && !r.RunsOrWaits()
	}
	switch {
	case job != (req.From == FromBody):
		if job {
			return p, fmt.Errorf("%w: run %s is a plain job: reset it from %q", ErrMisuse, v.Run, FromBody)
		}
		return p, fmt.Errorf("%w: run %s saved calls: reset it from one of them or from %q", ErrMisuse, v.Run, FromStart)
	case req.From == FromBody, req.From == FromStart:
	default:
		r, ok := byKey[req.From]
		if !ok {
			return p, fmt.Errorf("%w: run %s has no call %q in its current attempt", ErrNotFound, v.Run, req.From)
		}
		p.fromSeq = r.Seq
		if err := p.compensated(calls, r, req.KeepCompensated); err != nil {
			return p, err
		}
	}
	raise := map[string]bool{}
	if req.From == FromBody && v.BodyDefinite {
		raise[BodyKey(v.Instance)] = true
	}
	for _, r := range calls {
		if r.Seq < p.fromSeq {
			p.Kept = append(p.Kept, r.Key)
			continue
		}
		if r.Kind == KindDo && r.Declined() {
			raise[r.Request] = true
		}
		for _, c := range calls { // an undone effect made again under its old key would come back as undone
			if c.Compensates == r.Key && c.Seq >= p.fromSeq && c.Status == StatusDone {
				for _, id := range v.identities(r) {
					raise[id] = true
				}
			}
		}
	}
	for _, k := range req.NextKey {
		r, ok := byKey[k]
		switch {
		case k == FromBody && req.From == FromBody:
			raise[BodyKey(v.Instance)] = true
			continue
		case !ok:
			return p, fmt.Errorf("%w: NextKey names %q, which the run's current attempt has not made", ErrNotFound, k)
		case r.Seq < p.fromSeq:
			return p, fmt.Errorf("%w: NextKey names %s, which is before the reset point %s and does not run again: reset from it or earlier", ErrMisuse, k, p.From)
		case r.Kind != KindDo && r.Kind != KindCall && r.Kind != KindSpawn:
			return p, fmt.Errorf("%w: NextKey names %s, a %s: only a Do, a Call or a Spawn keeps its key across resets", ErrMisuse, k, r.Kind)
		}
		for _, id := range v.identities(r) {
			raise[id] = true
		}
		if r.Kind == KindSpawn && !r.Finished() {
			for _, id := range v.unlinked(r) {
				raise[id] = true
			}
		}
	}
	for id := range raise {
		p.Raises = append(p.Raises, id)
	}
	slices.Sort(p.Raises)
	p.describe(v, calls, raise, req.DropSignals)
	return p, nil
}

// identities are what the decline counts of a record's keys are kept under:
// the request of a Do, the child of a Call, each child of a Spawn.
func (v View) identities(r Record) []string { return identities(v.Children, r) }

// unlinked are the children an earlier attempt's Spawn of this id started,
// which r would take up again and had not when its process died. One no
// attempt started has sent nothing, so it needs no new key.
func (v View) unlinked(r Record) []string {
	kept := map[string]bool{} // another call's now
	for _, c := range v.Children {
		kept[c.Identity] = c.Record != r.Key
	}
	var out []string
	for _, s := range v.Past {
		for _, c := range s.Children {
			if id, _, _ := strings.Cut(c.Record, "#"); s.Instance == v.Instance && id == r.ID && !kept[c.Identity] {
				out = append(out, c.Identity)
			}
		}
	}
	return out
}

func identities(children []ChildLink, r Record) []string {
	if r.Kind != KindSpawn {
		if r.Request == "" {
			return nil
		}
		return []string{r.Request}
	}
	var out []string
	for _, c := range children {
		if c.Record == r.Key {
			out = append(out, c.Identity)
		}
	}
	return out
}

// compensated applies the saga rule: a reset never keeps an effect whose
// compensation it sends to history. When x is not itself a compensation, the
// point moves back to the earliest kept call whose finished compensation is
// at or after it; an unknown compensation there refuses the reset, since only
// the provider knows whether the effect stands.
func (p *ResetPlan) compensated(calls []Record, x Record, keep bool) error {
	if x.Compensates != "" {
		return nil
	}
	for {
		var move *Record
		for _, e := range calls {
			if e.Seq >= p.fromSeq {
				continue
			}
			var done, unknown []string
			for _, c := range calls {
				if c.Compensates != e.Key || c.Seq < p.fromSeq {
					continue
				}
				if c.Status == StatusDone {
					done = append(done, c.Key)
				} else if c.Unknown() {
					unknown = append(unknown, c.Key)
				}
			}
			switch {
			case keep:
				if len(done)+len(unknown) > 0 {
					if p.Unsafe == nil {
						p.Unsafe = map[string][]string{}
					}
					p.Unsafe[e.Key] = append(done, unknown...)
				}
			case len(unknown) > 0: // whatever the other compensations did
				return fmt.Errorf("%w: nobody knows whether %s undid %s: reset from %s so it runs again under its own key; or check the provider and reset from %s with NextKey(%q) when it was undone, or with KeepCompensated when it was not",
					ErrMisuse, strings.Join(unknown, ", "), e.Key, unknown[0], e.Key, e.Key)
			case len(done) > 0 && move == nil:
				move = &e
				p.Why = fmt.Sprintf("moved from %s to %s: %s undid %s, and this reset sends it to history", p.Requested, e.Key, strings.Join(done, ", "), e.Key)
			}
		}
		if move == nil {
			return nil
		}
		p.fromSeq, p.From = move.Seq, move.Key
	}
}

// describe fills the calls that run again and the unknown ones of the past.
func (p *ResetPlan) describe(v View, calls []Record, raise map[string]bool, drop bool) {
	untaken := map[string]string{} // signal name: the oldest kept record free after the reset
	took := map[string]bool{}
	for _, r := range calls {
		if (r.Seq < p.fromSeq || drop) && r.Took != "" { // dropped: the signals it took stay taken
			took[r.Took] = true
		}
	}
	for _, r := range v.Records {
		if r.Kind == KindSignal && !took[r.Key] && untaken[r.ID] == "" {
			untaken[r.ID] = r.Key
		}
	}
	seen := map[string]bool{}
	var before []string
	for _, r := range calls {
		seen[r.Key] = true
		if r.Seq < p.fromSeq {
			continue
		}
		c := PlannedCall{Key: r.Key, Kind: r.Kind, Action: r.Action, DependsOn: slices.Clone(before), Status: r.Status, Unknown: r.Unknown(), Ended: r.Ended}
		switch r.Kind {
		case KindDo:
			n := v.Declines[r.Request]
			if raise[r.Request] {
				n++
			}
			c.NewKey = WithDecline(r.Request, n)
			c.NoKey = !r.Keyed && !r.ReadOnly && (r.Status == StatusDone || c.Unknown)
		case KindRun:
			c.NewKey = v.Instance + "/" + r.ID + "~a" + strconv.Itoa(p.Attempt)
			c.NoKey = !r.ReadOnly && (r.Status == StatusDone || c.Unknown)
		case KindCall, KindSpawn:
			for _, l := range v.Children {
				if l.Record == r.Key {
					c.Children = append(c.Children, l)
				}
			}
		case KindWait, KindSelect:
			for _, name := range strings.Split(r.Action, " | ") {
				name, _, _ = strings.Cut(name, " ")
				if k := untaken[name]; k != "" {
					c.Signal = k
					break
				}
			}
		}
		for _, o := range calls {
			if o.Compensates == r.Key && o.Status != StatusFailed {
				c.CompensatedBy = append(c.CompensatedBy, o.Key)
			}
			if o.Key != r.Key && o.Kind == r.Kind && o.ID == r.ID && r.InputFP != "" && o.InputFP == r.InputFP && o.Seq >= p.fromSeq {
				c.EqualTo = append(c.EqualTo, o.Key)
			}
		}
		if r.RunsOrWaits() && r.Kind != KindSleep {
			before = append(before, r.Key)
		}
		p.Again = append(p.Again, c)
	}
	for _, s := range v.Past {
		for _, r := range s.Records {
			if s.Generation == v.Generation && r.Unknown() && !seen[r.Key] && !slices.Contains(p.Unknown, r.Key) {
				p.Unknown = append(p.Unknown, r.Key)
			}
		}
	}
}
