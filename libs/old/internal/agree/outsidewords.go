package agree

import (
	"cmp"
	"fmt"
	"strings"

	"github.com/ubgo/workflow/journal"
)

const hidesOutside = "undo asks a person about work outside any saved call, and hides that it may have been given back"

// holdOutsideCalls holds what undo says of the body of a run and of a generation whose history was deleted:
// where Standings knows that a refund of it may have worked, or did, the person who is to look at the
// provider has to hear of that refund, or gives the money back once more.
func (h *history) holdOutsideCalls(s *said) (found []Contradiction) {
	names := map[at]string{}
	for _, b := range h.bodies {
		names[at{b.id.Run, b.id.Generation, b.id.Attempt, "", false}] = b.name
	}
	for _, l := range h.pruned {
		names[at{l.run, l.n, l.attempt, "", true}] = l.name
	}
	for _, x := range s.all {
		if x.Live || x.Gone || !x.Pruned && !x.Body() || x.Word == "" {
			continue
		}
		name := names[at{x.Run, x.Generation, x.Attempt, "", x.Pruned}]
		why, isAsked := s.reasons[name]
		by := x.By[strings.LastIndex(x.By, "/")+1:]
		if !isAsked || by == "" || strings.Contains(why, by) {
			continue
		}
		found = append(found, Contradiction{hidesOutside, fmt.Sprintf("%s: %s; Standings says %q by %s",
			name, why, cmp.Or(x.Word, journal.UndoneUnknown), x.By)})
	}
	return found
}

// holdGone is the same for a run that the store no longer has.
func holdGone(all []journal.Standing, reasons map[string]string) (found []Contradiction) {
	for _, x := range all {
		by := x.By[strings.LastIndex(x.By, "/")+1:]
		if !x.Gone || by == "" {
			continue
		}
		for name, why := range reasons {
			if PathOf(name) == PathOf(x.Path) && strings.Contains(why, "is no longer kept") && !strings.Contains(why, by) {
				found = append(found, Contradiction{hidesGone, fmt.Sprintf("%s: %s; Standings says %q by %s", name, why, x.Word, x.By)})
			}
		}
	}
	return found
}

const hidesGone = "undo asks a person about a run that is gone, and hides the refund of its call"
