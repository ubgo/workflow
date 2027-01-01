package agree

import (
	"cmp"
	"errors"
	"regexp"
	"strconv"
	"strings"

	"github.com/ubgo/workflow/journal"
)

// mayBeBackText is what a text says of something when a refund went out for it, and nobody knows
// whether that worked.
const mayBeBackText = "may have been given back"

// The kinds of a text that hides such a doubt, or has one of its own.
const (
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
