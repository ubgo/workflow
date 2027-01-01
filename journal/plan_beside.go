package journal

import (
	"cmp"
	"fmt"
	"slices"
	"strings"
)

// nobodyKnows stands behind the name of a thing of which nobody knows whether it was done.
const nobodyKnows = " (nobody knows whether it was done)"

// besideFailed names what stands, or may, after a call that failed and is made again.
// The body went on past the failure, as to another card. When the call works now, the
// body may go another way and never come to what it did instead, which then stands
// beside it, whatever its key. s is the attempt that is made again, from is the first
// call of it that is, and left says whether something stands of the children of a call.
// It is "" when there is nothing to say.
func (v View) besideFailed(s Stretch, from int64, left func(call string) (bool, error)) (string, error) {
	calls := slices.Clone(s.Records)
	slices.SortFunc(calls, func(a, b Record) int { return cmp.Compare(a.Seq, b.Seq) })
	i := slices.IndexFunc(calls, func(r Record) bool { return r.Seq >= from && r.isFailedEffect() })
	if i < 0 {
		return "", nil
	}
	known, sure := map[string]bool{}, map[string]bool{} // by call: what stands or may, and what is known to
	doubt := map[string]string{}                        // by call: that it may have been given back
	for _, x := range v.Stands() {
		r, ok := s.has(x.Record.Key)
		if !ok || !x.isOf(s.Instance) || x.GivenBack || r.Compensates != "" ||
			x.Attempt != s.Attempt && (x.sent == "" || x.sent != s.SentKey(r)) { // notesOnDone and notesOnOlder tell of another request
			continue
		}
		known[r.Key], sure[r.Key] = true, sure[r.Key] || x.happened()
		doubt[r.Key] = cmp.Or(doubt[r.Key], x.doubt().aside())
	}
	var failed, waits, stands []string // waits: failed calls after the last that stands, so far
	for n, r := range calls[i:] {
		some := n > 0 && known[r.Key]
		if some && (r.Kind == KindCall || r.Kind == KindSpawn) {
			var err error
			if some, err = left(r.Key); err != nil {
				return "", err
			}
		}
		switch {
		case some && sure[r.Key]:
			stands = append(stands, r.Key+doubt[r.Key])
		case some:
			stands = append(stands, r.Key+nobodyKnows+doubt[r.Key])
		case r.isFailedEffect():
			waits = append(waits, r.Key)
			continue
		default:
			continue
		}
		failed, waits = append(failed, waits...), nil
	}
	if len(stands) == 0 {
		return "", nil
	}
	return fmt.Sprintf("the body went on after %s failed, and made %s: if a call that failed works this time and the body goes another way, that stands beside it",
		strings.Join(failed, ", "), strings.Join(stands, ", ")), nil
}

// isFailedEffect reports whether the call failed and does something when it works.
func (r Record) isFailedEffect() bool {
	return r.Status == StatusFailed && r.isEffect() && !r.OnlyLooks() && r.Compensates == ""
}

// notesOnBeside say it of the run's own calls.
func (p *planner) notesOnBeside() ([]string, error) {
	text, err := p.view.besideFailed(p.view.stretches()[0], p.from.Seq, func(call string) (bool, error) {
		left, err := p.view.childrenLeftBehind(p.read, call, func(ChildLink) bool { return true })
		return len(left.kids) > 0, err
	})
	if err != nil || text == "" {
		return nil, err
	}
	return []string{text}, nil
}
