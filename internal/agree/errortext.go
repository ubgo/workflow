package agree

import (
	"slices"
	"strings"

	"github.com/ubgo/workflow/journal"
)

// sinceMark begins the calls that were given back since a run below ended, in the error of a run that
// quotes the list of the run below.
const sinceMark = "; given back since: "

// notAllOfIt stands behind a call that was given back but for a part, which the list of what is left
// has to name or to count.
const notAllOfIt = " (but not all of it)"

// errorText is the error of a failed run, cut into what it quotes and what the run says itself.
type errorText struct {
	quoted string   // the error of a run below, with the list of that one; "" when there is none
	since  []string // the calls that the run says were given back since
	list   string   // its own list of what was not given back
	isList bool     // it has one
}

// textOf cuts the error of the run. What a run below said of itself ends with a list too, and stands
// before all that the library adds for the run.
func (h *history) textOf(v journal.View) (t errorText) {
	own, end := v.Err.Msg, 0
	note := func(msg string) {
		if !strings.Contains(msg, listMark) {
			return
		}
		at := strings.LastIndex(v.Err.Msg, ": "+msg)
		if to := at + len(": "+msg); at >= 0 && (to > end || to == end && len(msg) > len(t.quoted)) {
			end, own, t.quoted = to, v.Err.Msg[to:], msg
		}
	}
	for _, r := range v.Records {
		if r.Err != nil {
			note(r.Err.Msg)
		}
	}
	for run, below := range h.views {
		if run != v.Run && below.Err != nil {
			note(below.Err.Msg)
		}
	}
	if at := strings.LastIndex(own, listMark); at >= 0 {
		own, t.list, t.isList = own[:at], own[at+len(listMark):], true
	}
	if at := strings.LastIndex(own, sinceMark); at >= 0 {
		t.since = slices.Collect(strings.SplitSeq(withoutMore(own[at+len(sinceMark):]), ", "))
	}
	return t
}

// withoutMore is a list without the words at its end that say how many more there are.
func withoutMore(list string) string {
	if more := moreLeft.FindStringIndex(list); more != nil {
		return list[:more[0]]
	}
	return list
}

// leavesOlder reports whether the error says that an older attempt's call of that name left something,
// or may with one of those that it only counts. What Standings says at the path may be of that one.
func (t errorText) leavesOlder(key string) bool {
	return t.isList && moreLeft.MatchString(t.list) || t.isList && slices.ContainsFunc(strings.Split(withoutMore(t.list), ", "), func(name string) bool {
		n := readNamed(name)
		return n.attempt > 0 && (PathOf(n.key) == PathOf(key) || IsBelow(PathOf(n.key), PathOf(key)))
	})
}

// holdSince holds what the error says was given back since to Standings: nothing of it may be left, but for
// a part that the error speaks of.
func (h *history) holdSince(t errorText, s *said, say func(kind, name, text string), text string) {
	for _, name := range t.since {
		n := readNamed(name)
		if strings.HasSuffix(name, notAllOfIt) && t.isList {
			continue // holdErrorDoubt holds what the list says of the part
		}
		if n.attempt > 0 || t.leavesOlder(n.key) || isAround(PathOf(n.key), slices.Concat(h.late, h.gaveUp)...) {
			continue // Standings tells the attempts of a child apart, and not those of its caller
		}
		if slices.ContainsFunc(s.all, func(x journal.Standing) bool {
			at := PathOf(x.Path + "/" + x.Record.Key)
			return isOpen(x) && (at == PathOf(n.key) || IsBelow(at, PathOf(n.key)))
		}) {
			say(sinceIsLeft, name, text)
		}
	}
}
