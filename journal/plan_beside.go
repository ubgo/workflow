package journal

import (
	"fmt"
	"slices"
	"strings"
)

// besideFailed names what stands, or may, after a call that failed and is made again.
// The body went on past the failure, as to another card. When the call works now, the
// body may go another way and never come to what it did instead, which then stands
// beside it, whatever its key. s is the attempt that is made again, from is the first
// call of it that is, and left says whether something stands of the children of a call.
// It is "" when there is nothing to say.
func (v View) besideFailed(s Stretch, from int64, left func(call string) (bool, error)) (string, error) {
	var failed, stands []string
	first := int64(0)
	for _, r := range s.Records {
		if r.Seq >= from && r.isEffect() && !r.hasNoEffect() && r.Compensates == "" && r.Status == StatusFailed {
			if len(failed) == 0 || r.Seq < first {
				first = r.Seq
			}
			failed = append(failed, r.Key)
		}
	}
	if len(failed) == 0 {
		return "", nil
	}
	last := first // of the calls that stand
	for _, x := range v.Stands() {
		r := x.Record
		if x.Generation != s.Generation || x.Attempt != s.Attempt || x.GivenBack || r.Seq <= first || r.Compensates != "" || r.Status != StatusDone {
			continue
		}
		if r.Kind == KindCall || r.Kind == KindSpawn {
			if some, err := left(r.Key); err != nil {
				return "", err
			} else if !some {
				continue
			}
		}
		stands, last = append(stands, r.Key), max(last, r.Seq)
	}
	if len(stands) == 0 {
		return "", nil
	}
	failed = slices.DeleteFunc(failed, func(key string) bool { return s.record(key).Seq > last })
	return fmt.Sprintf("the body went on after %s failed, and did %s: if a call that failed works this time and the body goes another way, that stands beside it",
		strings.Join(failed, ", "), strings.Join(stands, ", ")), nil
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
