package agree

import (
	"cmp"
	"errors"
	"fmt"
	"regexp"
	"slices"
	"strconv"
	"strings"

	"github.com/ubgo/workflow/journal"
)

// mayBeBackText is what a text says of something when a refund went out for it, and nobody knows
// whether that worked.
const mayBeBackText = "may have been given back"

// mayBeBackWords are what the error of a run says of that behind a name, of all of it or of a part.
var mayBeBackWords = regexp.MustCompile(` \((?:a part of )?it ` + mayBeBackText + `[^()]*\)`)

// The kinds of a text that hides such a doubt, or has one of its own.
const (
	errorHidesDoubt    = "the error of the run says that something was not given back, and nobody knows whether it was"
	errorHidesRefund   = "the error of the run says that a call was not given back, and hides the refund of it"
	errorDoubts        = "the error of the run says that something may have been given back, and Standings says that it was not"
	quoteHidesRefund   = "the error of the run quotes that a run below left something, and hides that it was given back, or may have been"
	sinceIsLeft        = "the error of the run says that something was given back since, and Standings says that it stands or may"
	noteHidesDoubt     = "a note of a reset's plan says that something stands, and nobody knows whether it was given back"
	questionHidesDoubt = "the question of a reset says that nothing gave something back, and nobody knows whether it was"
)

// speaksOfDoubt reports whether a text says that something may be back: by a refund that nobody
// knows the end of, or by an undo that began.
func speaksOfDoubt(text string) bool {
	return speaksOfUndo(text) || strings.Contains(text, mayBeBackText)
}

// isUnsure reports whether Standings says that it may have been given back.
func isUnsure(x journal.Standing) bool { return x.Word == journal.UndoneUnknown }

// isDoubted reports whether Standings says of each of the tries that are open that it may have been
// given back. It is false when there is none.
func isDoubted(tries []journal.Standing) bool {
	isOne := false
	for _, x := range tries {
		if !isOpen(x) {
			continue
		}
		if !isUnsure(x) {
			return false
		}
		isOne = true
	}
	return isOne
}

// namedInError is one name of the list in the error of a run.
type namedInError struct {
	key     string // the call, or the calls that lead to it: "parcel#0/charge#0"
	attempt int    // 0 when it names none
	deleted int    // the generation whose history was deleted, 0 for a call
}

// readNamed reads a name of the list, in which deletedMark stands for the words of a deleted history.
func readNamed(name string) (n namedInError) {
	name, _, _ = strings.Cut(name, " (")
	if of := ofAttempt.FindStringSubmatch(name); of != nil {
		n.attempt, _ = strconv.Atoi(of[1])
		name = ofAttempt.ReplaceAllString(name, "")
	}
	if of, number, is := strings.Cut(name, deletedMark); is {
		name = of
		n.deleted, _ = strconv.Atoi(number)
	}
	n.key = strings.TrimSuffix(name, "/")
	return n
}

// triesOf are what Standings says of the calls with the name. One of the run itself is known by its
// attempt: the newest when the name tells none. Of one below it every try counts.
func (s *said) triesOf(v journal.View, n namedInError) (out []journal.Standing) {
	const ofBody = "the work of the body"
	if n.deleted > 0 {
		return s.deletedAt(generation{PathOf(n.key), n.deleted})
	}
	if body, is := strings.CutSuffix(n.key, ofBody); is && strings.Contains(n.key, "/") {
		return s.bodyAt(PathOf(body))
	}
	own := strings.TrimPrefix(n.key, fmt.Sprintf("g%d/", v.Generation))
	for _, x := range s.all {
		switch {
		case x.Pruned:
		case strings.Contains(own, "/"):
			if x.Record.Key != "" && PathOf(x.Path+"/"+x.Record.Key) == PathOf(own) {
				out = append(out, x)
			}
		case x.Path != "" || x.Generation != v.Generation || x.Attempt != cmp.Or(n.attempt, v.Attempt):
		case x.Record.Key == own && own != "", x.Body() && own == ofBody:
			out = append(out, x)
		}
	}
	return out
}

// holdErrorDoubt holds each name in the error of the failed run to what Standings says: of what may
// have been given back the error has to say so, or a person who reads it gives it back by hand once
// more. s is what Standings says of the run as it knew itself when it failed.
func (h *history) holdErrorDoubt(v journal.View, list string, s *said, say func(kind, name, text string)) {
	for name := range strings.SplitSeq(deletedWords.ReplaceAllString(withoutMore(list), deletedMark+"$1"), ", ") {
		n := readNamed(name)
		tries := s.triesOf(v, n)
		switch {
		case !speaksOfDoubt(name) && isRefunded(v, n):
			say(errorHidesRefund, name, v.Err.Msg)
		case isAround(PathOf(n.key), slices.Concat(h.late, h.gaveUp)...): // what came after the end of the call the error does not know
		case !speaksOfDoubt(name) && isDoubted(tries) && !strings.HasSuffix(v.Err.Msg, askUndo): // it says itself that it may be old
			say(errorHidesDoubt, name, v.Err.Msg)
		case mayBeBackWords.MatchString(name) && slices.ContainsFunc(tries, isOpen) && !slices.ContainsFunc(tries, isUnsure):
			say(errorDoubts, name, v.Err.Msg)
		}
	}
}

// askUndo ends the error of a run when something below it went on alone since.
const askUndo = "ask undo.Plan what stands before you pay or give back by hand"

// holdQuoted holds the list that the error of the failed run only quotes, from the error of a run below:
// that was true when the run below ended. When the order gave it back since, or may have, its own
// words behind the quote have to speak of that call, or they send a person to give it back once more.
func (h *history) holdQuoted(v journal.View, t errorText, s *said, say func(kind, name, text string)) {
	at := strings.LastIndex(t.quoted, listMark)
	if at < 0 || strings.Contains(t.quoted[at:], sinceMark) {
		return
	}
	owner := v // the run that wrote the list: the one with the shortest error that ends the same
	for _, below := range h.views {
		isShorter := owner.Run == v.Run || below.Err != nil && len(below.Err.Msg) < len(owner.Err.Msg)
		if below.Run != v.Run && below.Err != nil && isShorter && strings.Contains(below.Err.Msg, listMark) && strings.HasSuffix(t.quoted, below.Err.Msg) {
			owner = below
		}
	}
	root := h.paths[owner.Run]
	if owner.Run == v.Run || isAround(root, slices.Concat(h.late, h.gaveUp)...) {
		return
	}
	says := t.since
	if t.isList {
		says = append(slices.Clone(says), strings.Split(withoutMore(t.list), ", ")...)
	}
	list := withoutMore(t.quoted[at+len(listMark):])
	within := said{} // with the paths as the owner sees them
	for _, x := range s.all {
		if at := PathOf(x.Path); at == root || IsBelow(at, root) {
			x.Path = strings.TrimPrefix(strings.TrimPrefix(at, root), "/")
			within.all = append(within.all, x)
		}
	}
	for name := range strings.SplitSeq(deletedWords.ReplaceAllString(list, deletedMark+"$1"), ", ") {
		at := PathOf(root + "/" + readNamed(name).key)
		if slices.ContainsFunc(says, func(own string) bool { return isAround(PathOf(readNamed(own).key), at) }) {
			continue // holdSince and holdErrorDoubt hold what it says there
		}
		isBack := func(x journal.Standing) bool { return !x.Live && !x.Gone && x.Word != "" }
		tries := within.triesOf(owner, readNamed(name))
		if moreLeft.MatchString(t.list) && slices.ContainsFunc(tries, isUnsure) {
			continue // it may be one of those that the run only counts
		}
		if len(tries) > 0 && !slices.ContainsFunc(tries, func(x journal.Standing) bool { return !isBack(x) }) && !speaksOfDoubt(name) {
			say(quoteHidesRefund, root+"/"+name, v.Err.Msg)
		}
	}
}

// isRefunded reports whether the newest attempt of the run has the call that is named, and a refund
// of it that worked, or may have, by the saved calls of the run alone.
func isRefunded(v journal.View, n namedInError) bool {
	own := strings.TrimPrefix(n.key, fmt.Sprintf("g%d/", v.Generation))
	if n.deleted > 0 || n.attempt != 0 && n.attempt != v.Attempt {
		return false
	}
	return slices.ContainsFunc(v.Records, func(r journal.Record) bool { return r.Compensates == own && own != "" && !r.NothingLeft && acted(r) })
}

// holdNoteDoubt holds the notes of a reset's plan that name a call of the run as standing.
func holdNoteDoubt(v journal.View, s *said, plan journal.ResetPlan, say func(kind, name, text string)) {
	isHidden := func(key string, attempt int, text string) bool {
		var tries []journal.Standing
		for _, x := range s.all {
			if x.Path == "" && !x.Pruned && x.Generation == v.Generation && x.Record.Key == key && cmp.Or(attempt, x.Attempt) == x.Attempt {
				tries = append(tries, x)
			}
		}
		return isDoubted(tries) && !speaksOfDoubt(text)
	}
	for _, note := range plan.Notes {
		holdNoteWords(s, note, say)
		if m := olderNote.FindStringSubmatch(note); m != nil {
			for part := range strings.SplitSeq(m[2], " and ") {
				number, _, _ := strings.Cut(part, " ")
				if attempt, _ := strconv.Atoi(number); isHidden(strings.TrimPrefix(m[1], "the body"), attempt, part) {
					say(noteHidesDoubt, m[1], note)
				}
			}
		}
		if m := besideNote.FindStringSubmatch(note); m != nil {
			for part := range strings.SplitSeq(m[1], ", ") {
				if key, _, _ := strings.Cut(part, " "); isHidden(key, 0, part) {
					say(noteHidesDoubt, key, note)
				}
			}
		}
	}
}

// The words of the question that refuses a reset: the run of a child, the call in it and the attempt.
var (
	askedOf   = regexp.MustCompile(`^child \S+ \((\S+)\) made (\S+#\d+) in attempt (\d+)`)
	bodyAsked = regexp.MustCompile(`^the body of child \S+ \((\S+)\)() ran in attempt (\d+) and saved no call`)
	nextAsked = regexp.MustCompile(`, and (child |the body of child )`)
)

// asked is one thing that a question asks about.
type asked struct{ run, key, attempt, text string } // key: "" for the body of a job

// askedIn reads what the question asks about: "child A (run) made K in attempt N, and child B ...,
// which stands or may, and nothing says it was given back: ...".
func askedIn(question string) (out []asked) {
	list, _, isAsked := strings.Cut(strings.TrimPrefix(question, journal.ErrMisuse.Error()+": "), ", which stands or may, ")
	if !isAsked {
		return nil
	}
	for part := range strings.SplitSeq(nextAsked.ReplaceAllString(list, "\n$1"), "\n") {
		m := askedOf.FindStringSubmatch(part)
		if m == nil {
			m = bodyAsked.FindStringSubmatch(part)
		}
		if m != nil {
			out = append(out, asked{m[1], m[2], m[3], part})
		}
	}
	return out
}

// holdQuestions asks for a reset that makes each child of the run anew, and holds the question that
// refuses it: it says that nothing is known to have given back what the child did.
func holdQuestions(v journal.View, s *said, read journal.ReadRun, say func(kind, name, text string)) {
	for _, r := range v.Records {
		if r.Kind != journal.KindCall && r.Kind != journal.KindSpawn {
			continue
		}
		_, err := journal.PlanReset(v, journal.ResetRequest{From: r.Key, NextKey: []string{r.Key}}, read)
		if err == nil || errors.As(err, new(*journal.ForwardError)) {
			continue
		}
		for _, q := range askedIn(err.Error()) {
			var tries []journal.Standing
			for _, x := range s.all {
				isIt := x.Body() && q.key == "" || x.Record.Key != "" && journal.CallName(x.Generations, x.Generation, x.Record.Key) == q.key
				if isIt && string(x.Run) == q.run && strconv.Itoa(x.Attempt) == q.attempt && !x.Pruned {
					tries = append(tries, x)
				}
			}
			if isDoubted(tries) && !speaksOfDoubt(q.text) {
				say(questionHidesDoubt, cmp.Or(q.key, "the body")+" of run "+q.run, err.Error())
			}
		}
	}
}
