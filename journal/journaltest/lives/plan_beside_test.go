package lives_test

import (
	"fmt"
	"math/rand"
	"regexp"
	"slices"
	"testing"

	"github.com/ubgo/workflow/journal"
)

// standsInLine are the words of a line that says that something stands, and not only that a
// call is made again.
var standsInLine = regexp.MustCompile(`stands beside it|done and stands|becomes a new one|left child|stays as it is|stay as they are`)

var otherInLine = regexp.MustCompile(`(^|[^\w-])other#0($|\W)`)

// olderInLine says of a charge with no key that an attempt before the last may have made it.
var olderInLine = regexp.MustCompile(`(^|[^\w-])other#0 of attempt \d+ may have happened`)

// besides makes each reset that an operator can ask for, and lets every call work. It
// returns the first charge of the second card that stands beside one of the first card then,
// and that no note of the plan says that of. That the plan lists the second card among the
// calls that are made again is not enough: the body never comes to it.
func (st *planStory) besides(count map[string]int) string {
	v, err := st.view("o")
	if err != nil {
		return err.Error()
	}
	from := []string{journal.FromStart}
	for _, r := range v.Records {
		if r.RunsOrWaits() {
			from = append(from, r.Key)
		}
	}
	for _, f := range from {
		req := journal.ResetRequest{From: f}
		p, err := journal.PlanReset(v, req, st.view)
		if err != nil {
			count["refused plans"]++
			continue
		}
		then := st.after("none")
		if _, err := then.reset("o", req); err != nil {
			return fmt.Sprintf("%+v has a plan and is refused: %v", req, err)
		}
		_ = then.run()
		for i, old := range st.till {
			if old.call != "other" || len(then.till[i].tries) > len(old.tries) || !then.paidFirst(st, old) {
				continue
			}
			count["stands beside the first card"]++
			// Unknown is the list of what an older attempt may have done, and a note says it for a
			// child: both tell of a charge that got no answer.
			told := slices.ContainsFunc(p.Notes, func(l string) bool { return standsInLine.MatchString(l) && otherInLine.MatchString(l) }) ||
				!old.answered && (slices.ContainsFunc(p.Unknown, otherInLine.MatchString) || slices.ContainsFunc(p.Notes, olderInLine.MatchString))
			if !told {
				return fmt.Sprintf("no note says that a charge of the second card stands beside one of the first\n    charge %d of %+v\n    from %s: notes %q, unknown %q",
					i, *old, f, p.Notes, p.Unknown)
			}
		}
	}
	return ""
}

// paidFirst reports whether the first card was asked again since the story before, where
// the charge of the second one is.
func (st *planStory) paidFirst(before *planStory, other *charged) bool {
	for i, c := range st.till {
		if c.call == "card" && c.run == other.run && c.item == other.item && c.generation == other.generation &&
			(i >= len(before.till) || len(c.tries) > len(before.till[i].tries)) {
			return true
		}
	}
	return false
}

// A first card failed and a second one paid. When a reset asks the first again and it pays,
// the plan has said that the charge of the second stands beside it.
func TestAPlanNamesTheSecondCardThatStandsBesideTheFirst(t *testing.T) {
	const stories = 60 // of a table, picked at random and the same each time: under the race detector each takes a while
	for _, place := range []placeOfPay{inOrder, inChild, inItem, inGrand} {
		for _, keyed := range []bool{true, false} {
			t.Run(fmt.Sprintf("%s/keyed=%v", place, keyed), func(t *testing.T) {
				t.Parallel()
				count, wrong, shortest, some := map[string]int{}, 0, "", rand.New(rand.NewSource(1))
				for range stories {
					st := &planStory{any: some, place: place, keyed: keyed, gens: 1, other: true, small: true,
						table: &runTable{runs: map[journal.RunID][]byte{}}, size: map[string]int{}, starts: map[string]int{}}
					st.play(1)
					if w := st.besides(count); w != "" {
						if wrong++; shortest == "" || len(w)+len(st.log) < len(shortest) {
							shortest = fmt.Sprintf("%s\n    %q", w, st.log)
						}
					}
				}
				t.Logf("%d stories: %v", stories, count)
				if count["stands beside the first card"] == 0 {
					t.Error("no second card stood beside the first: the table looks at nothing")
				}
				if wrong > 0 {
					t.Errorf("%d stories: %s", wrong, shortest)
				}
			})
		}
	}
}
