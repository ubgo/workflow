package lives

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"math/rand"
	"regexp"
	"slices"
	"strings"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/journal"
)

// charge is one charge as the bank has it.
type charge struct {
	path string         // the calls that lead to it, "s1/s2"; the charges of a plain job have the path of the job
	run  workflow.RunID // the run that made it
	what string         // which kind of step made it
	key  string         // the bank dedupes by it; "" for a request without one
	desk string         // the provider that got it: each has keys of its own
	gen  int            // the generation of that run
	back int            // how often it was given back
	try  int            // the last attempt of that run that asked for it
	// replaced: an operator asked for a new key for it. The request after that is another
	// one, whose error says nothing of this charge.
	replaced bool
}

// wordBank is the provider of a story. It knows what really happened, whatever the
// library was told.
type wordBank struct {
	r       *rand.Rand
	charges []*charge
	refunds map[string]bool // by key: a refund asked for again is not made again
	log     []string
	calm    bool // it answers every request
	// unclear: something happened of which the library cannot know how it ended, or that
	// it may be careful about. It must still never say that nothing stands when something
	// does, but "maybe" is an honest answer.
	unclear bool
	doubts  map[string]string // why nobody can know what was done at a path
	last    string            // the path that asked last
}

func (b *wordBank) say(format string, a ...any) { b.log = append(b.log, fmt.Sprintf(format, a...)) }

// standing are the charges at the path and below it that were not given back; "" is all.
func (b *wordBank) standing(path string) (out []*charge) {
	for _, c := range b.charges {
		if c.back == 0 && (path == "" || c.path == path || strings.HasPrefix(c.path, path+"/")) {
			out = append(out, c)
		}
	}
	return out
}

// current are those of standing that no request under a new key replaced.
func (b *wordBank) current(path string) []*charge {
	return slices.DeleteFunc(b.standing(path), func(c *charge) bool { return c.replaced })
}

// doubt notes that nobody can know what was done at the path.
func (b *wordBank) doubt(path, why string) {
	b.unclear = true
	if b.doubts[path] == "" {
		b.doubts[path] = why
	}
}

// lose notes that the reply of a request got lost.
func (b *wordBank) lose(path string) error {
	b.doubt(path, "a lost reply")
	return errLost
}

// whyMaybe is why the library may say "maybe" of the path: something nobody can know came
// at it, above it or below it. "" is no reason.
func (b *wordBank) whyMaybe(path string) string {
	for _, at := range slices.Sorted(maps.Keys(b.doubts)) {
		if at == path || at == "" || path == "" || strings.HasPrefix(at, path+"/") || strings.HasPrefix(path, at+"/") {
			return b.doubts[at]
		}
	}
	return ""
}

// ask is a request for a charge: c says who asks. It returns the id of the charge.
func (b *wordBank) ask(c charge) (string, error) {
	n := slices.IndexFunc(b.charges, func(o *charge) bool { return c.key != "" && o.key == c.key && o.desk == c.desk })
	x := b.r.Intn(100)
	b.last = c.path
	if b.calm {
		x = 0
	}
	switch {
	case x >= 85 && n < 0:
		b.say("  %s %s at %s: declined", c.what, c.path, c.desk)
		return "", errNo
	case x >= 78 && n < 0:
		b.say("  %s %s at %s: not made, and no answer", c.what, c.path, c.desk)
		return "", b.lose(c.path)
	}
	if n < 0 {
		n, b.charges = len(b.charges), append(b.charges, &c)
	}
	b.charges[n].try = c.try
	if x >= 66 {
		b.say("  %s %s at %s: charge %d made, and no answer", c.what, c.path, c.desk, n)
		return "", b.lose(c.path)
	}
	b.say("  %s %s at %s: charge %d made", c.what, c.path, c.desk, n)
	return fmt.Sprint(n), nil
}

// giveBack is a request to give back what of names when it is asked.
func (b *wordBank) giveBack(ctx context.Context, path string, of func() []*charge) (string, error) {
	key, x := callKey(ctx), b.r.Intn(100)
	again := b.refunds[key]
	if b.calm {
		x = 0
	}
	switch {
	case x >= 88 && !again:
		b.say("  refund of %s: refused", path)
		b.doubt(path, "a refused refund")
		return "", errNo
	case x >= 84 && !again:
		b.say("  refund of %s: not made, and no answer", path)
		return "", b.lose(path)
	}
	if !again {
		b.refunds[key] = true
		for _, c := range of() {
			c.back++
			b.say("  refund of %s: charge %d is back", path, slices.Index(b.charges, c))
		}
	}
	if x >= 78 {
		b.say("  refund of %s: made, and no answer", path)
		return "", b.lose(path)
	}
	return "back", nil
}

// told are the charges that a result names and that stand.
func (b *wordBank) told(ids string) (out []*charge) {
	for _, id := range strings.Fields(ids) {
		if c := b.charge(id); c.back == 0 {
			out = append(out, c)
		}
	}
	return out
}

func (b *wordBank) charge(id string) *charge {
	var n int
	if _, err := fmt.Sscan(id, &n); err != nil {
		panic(err)
	}
	return b.charges[n]
}

// bankUndo is a charge that undo can give back.
type bankUndo struct {
	name string
	bank *wordBank
}

func (u bankUndo) Name() string                              { return u.name }
func (bankUndo) CanUndo() bool                               { return true }
func (bankUndo) Run(context.Context, string) (string, error) { return "", errors.ErrUnsupported }
func (u bankUndo) Undo(ctx context.Context, _, id string) error {
	c := u.bank.charge(id)
	_, err := u.bank.giveBack(ctx, c.path+" by undo", func() []*charge { return []*charge{c} })
	return err
}

// attemptOrGeneration is the part of a name that says which attempt or generation did it.
var attemptOrGeneration = regexp.MustCompile(`^[ag][0-9]+$`)

// pathOf is the path that a name of undo or of Standings speaks of.
func pathOf(name string) string {
	var path []string
	for p := range strings.SplitSeq(name, "/") {
		if !attemptOrGeneration.MatchString(p) && p != journal.FromBody && p != "" {
			path = append(path, strings.TrimSuffix(p, "#0"))
		}
	}
	return strings.Join(path, "/")
}

// isNamed reports whether undo names the charge with one of the names: its call or the
// body of its plain job, of whichever attempt, or a generation that was pruned.
func (c *charge) isNamed(names []string) bool {
	return slices.ContainsFunc(names, func(name string) bool {
		at := pathOf(name)
		if attemptOrGeneration.MatchString(name[strings.LastIndex(name, "/")+1:]) { // a pruned generation, with all below it
			return at == "" || strings.HasPrefix(c.path, at+"/")
		}
		return c.path == at
	})
}
