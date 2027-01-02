package lives

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"maps"
	"math/rand"
	"regexp"
	"slices"
	"strconv"
	"strings"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/internal/agree"
)

// charge is one charge as the bank has it.
type charge struct {
	path   string         // the calls that lead to it, "s1/s2"; the charges of a plain job have the path of the job
	run    workflow.RunID // the run that made it
	what   string         // which kind of step made it
	key    string         // the bank dedupes by it; "" for a request without one
	desk   string         // the provider that got it: each has keys of its own
	gen    int            // the generation of that run
	back   int            // how often it was given back
	half   bool           // a half of it is back, by a refund that is no compensation: it stands for the rest
	try    int            // the last attempt of that run that asked for it
	first  int            // the first one
	at     []string       // where each attempt asked for it, as undo names the call of an older one: "a1/s1#1"
	told   bool           // it was answered
	mute   bool           // the step that made it asked to give it back, and got no answer: it was not
	byUndo bool           // undo gave it back
	// replaced: an operator asked for a new key for it. The request after that is another
	// one, whose error says nothing of this charge.
	replaced bool
}

// doubt is why nobody can know what was done.
type doubt struct {
	why string
	key string // the request that settles it when it is answered; "": none does
	at  int    // when it came, as a line of the log
}

// What the bank told of last.
const (
	saidCharge = "a charge"
	saidRefund = "a refund"
)

// aRefusedRefund says nothing of a charge that the bank answered again after it.
const aRefusedRefund = "a refused refund"

// wordBank is the provider of a story. It knows what really happened, whatever the
// library was told.
type wordBank struct {
	r          *rand.Rand
	charges    []*charge
	older      []*charge       // those of the order that had the id before
	askedBack  string          // a charge that was asked for under its key after undo had given it back
	oldKey     string          // a request of this order that had the key of one of them
	refunds    map[string]bool // by key: a refund asked for again is not made again
	log        []string
	calm       bool        // it answers every request
	forgets    bool        // it may say no to a charge that it made for an earlier attempt
	strict     bool        // it answers every request, and refuses every third refund
	drops      bool        // many a refund that was made gets no answer
	next       map[int]int // by attempt: what the bank says to the first request of it, nil for whatever comes
	undos      bool        // a key that it refused once it refuses for good, as two may ask with it at one time
	refused    map[string]bool
	heard      map[string]bool // by key: refunds that were made and told of, which the bank refuses after that; nil in most groups
	refundSays *int            // what it says to the next refund, nil for whatever comes
	refundsSay []int           // the same for the refunds to come, one after the other
	beside     func()          // what another process does while the bank has the next request of an undo
	mute       bool            // many a refund is not made and gets no answer
	// unclear: something happened of which the library cannot know how it ended, or that
	// it may be careful about. It must still never say that nothing stands when something
	// does, but "maybe" is an honest answer.
	unclear  bool
	doubts   map[string]doubt     // why nobody can know what was done at a path
	waiting  map[string][]doubt   // those of the other requests at it, as of a second child at the same place
	ever     map[string]string    // the same, but nothing settles it: what an earlier attempt says stays unclear
	replies  map[string]int       // when a request with a key was last answered, by path
	lost     map[string]bool      // the paths where a reply was ever lost
	owed     map[string][]*charge // what the refund at a path gave back that got no answer
	last     string               // the path that asked last
	answered *charge              // the last one that the bank told of
	refunded string               // the path of the last refund that it told of
	paid     []*charge            // and what that one gave back
	asked    map[string]*charge   // by attempt and path: what the last request there came to, nil for no charge
	isUndone bool                 // the undo of now asked for a refund
	unsealed string               // what it told of last, until the next payload is sealed
	pruned   bool                 // the store was asked to forget what it may
	open     map[string]bool      // the keys whose last request got no answer, and no other one a yes
	saidYes  map[string]bool      // the keys that got a yes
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
func (b *wordBank) doubt(path, why string) { b.doubtUntil(path, why, "") }

// doubtUntil notes it until the same request, under the key, is answered.
func (b *wordBank) doubtUntil(path, why, key string) {
	b.unclear = true
	b.ever[path] = why
	was, ok := b.doubts[path]
	if ok && was.key == "" && was.why != aRefusedRefund && why == aRefusedRefund { // a later answer may end that one (whyMaybeAt), and this one never
		return
	}
	now := doubt{why, key, len(b.log)}
	switch {
	case !ok || key == "": // one that nothing settles outlasts the others
		b.doubts[path] = now
	case was.key != "" && was.key != key:
		b.waiting[path] = append(b.without(path, key), now)
	}
}

// without are the doubts of the other requests at the path, but for that of the key.
func (b *wordBank) without(path, key string) []doubt {
	return slices.DeleteFunc(b.waiting[path], func(d doubt) bool { return d.key == key })
}

// answers settles the doubt about a request that is answered now.
func (b *wordBank) answers(c charge) {
	if c.key == "" {
		return
	}
	b.replies[c.path] = len(b.log)
	left := b.without(c.path, c.key)
	if b.doubts[c.path].key == c.key {
		delete(b.doubts, c.path)
		if len(left) > 0 {
			b.doubts[c.path], left = left[0], left[1:]
		}
	}
	b.waiting[c.path] = left
}

// lose notes that the reply of a request got lost.
func (b *wordBank) lose(path, key string) error {
	b.lost[path] = true
	b.doubtUntil(path, "a lost reply", key)
	return errLost
}

// askedAs is the key that says which request it was; "" when the key is that of a whole job.
func (c charge) askedAs() string {
	if c.what == partOfJob || c.what == jobPasses {
		return ""
	}
	return c.key
}

// whyMaybe is why the library may say "maybe" of the path: something nobody can know came
// at it or above it. "" is no reason.
func (b *wordBank) whyMaybe(path string) string {
	return cmp.Or(b.whyMaybeAt(path), b.whyMoved(path, b.whyMaybeAt))
}

// whyMoved is the reason at the place where a release put a call that was at the path before:
// both are one charge, and what became of it is known there.
func (b *wordBank) whyMoved(path string, why func(string) string) string {
	for _, c := range b.charges {
		if c.path != path && slices.ContainsFunc(c.at, func(at string) bool { return at[strings.Index(at, "/")+1:] == path }) {
			if w := why(c.path); w != "" {
				return w
			}
		}
	}
	return ""
}

func (b *wordBank) whyMaybeAt(path string) string {
	for _, at := range slices.Sorted(maps.Keys(b.doubts)) {
		d := b.doubts[at]
		if at == path || isBelow(path, at) && (d.why != aRefusedRefund || b.replies[path] <= d.at) {
			return d.why
		}
	}
	return ""
}

// whyEver is the same for what an earlier attempt did: a later one settles nothing there.
func (b *wordBank) whyEver(path string) string {
	return cmp.Or(b.whyEverAt(path), b.whyMoved(path, b.whyEverAt))
}

func (b *wordBank) whyEverAt(path string) string {
	for _, at := range slices.Sorted(maps.Keys(b.ever)) {
		if at == path || isBelow(path, at) {
			return b.ever[at]
		}
	}
	return ""
}

func isBelow(path, at string) bool { return agree.IsBelow(path, at) }

// ask is a request for a charge: c says who asks. It returns the id of the charge.
func (b *wordBank) ask(c charge) (string, error) {
	id, err := b.answerTo(c)
	switch {
	case c.key == "":
	case err == nil: // whatever comes after it, the charge of this key was made
		b.open[c.key], b.saidYes[c.key] = false, true
	default:
		b.open[c.key] = errors.Is(err, errLost) && !b.saidYes[c.key]
	}
	return id, err
}

func (b *wordBank) answerTo(c charge) (string, error) {
	n := slices.IndexFunc(b.charges, func(o *charge) bool { return c.key != "" && o.key == c.key && o.desk == c.desk })
	if slices.ContainsFunc(b.older, func(o *charge) bool { return c.key != "" && o.key == c.key && o.desk == c.desk }) {
		b.oldKey = c.path
	}
	if n >= 0 && b.charges[n].byUndo {
		b.askedBack = fmt.Sprintf("charge %d of %s, by attempt %d", n, c.path, c.try)
		b.say("  %s %s at %s: asked for again under the key of charge %d, which undo gave back", c.what, c.path, c.desk, n)
	}
	x := b.r.Intn(100)
	if told, ok := b.next[c.try]; ok && c.gen == 1 {
		x = told
		delete(b.next, c.try)
	}
	b.last = c.path
	here := attemptPath(c.try, c.path)
	b.note(here, nil)
	for _, o := range b.standing(c.path) { // a prune deleted the run that asked before: the new one knows nothing of it
		o.replaced = o.replaced || b.pruned && o.path == c.path && o.run != c.run
	}
	if b.calm || b.strict {
		x = 0
	}
	switch {
	case x >= 85 && n < 0:
		b.say("  %s %s at %s: declined", c.what, c.path, c.desk)
		return "", errNo
	case x >= 78 && n < 0:
		b.say("  %s %s at %s: not made, and no answer", c.what, c.path, c.desk)
		return "", b.lose(c.path, c.askedAs())
	}
	if x >= 85 && b.forgets && c.askedAs() != "" && b.charges[n].told && b.charges[n].try < c.try {
		b.say("  %s %s at %s: declined, though charge %d was made", c.what, c.path, c.desk, n)
		return "", errNo
	}
	if n < 0 {
		c.first = c.try
		n, b.charges = len(b.charges), append(b.charges, &c)
	}
	if b.charges[n].run == c.run { // a run that asks again was not deleted
		b.charges[n].replaced = false
	}
	b.charges[n].try, b.charges[n].path = c.try, c.path // a release may have moved the call
	b.charges[n].at = append(b.charges[n].at, here)
	b.note(here, b.charges[n])
	if x >= 66 {
		b.say("  %s %s at %s: charge %d made, and no answer", c.what, c.path, c.desk, n)
		return "", b.lose(c.path, c.askedAs())
	}
	b.charges[n].told, b.charges[n].mute = true, false
	b.answered, b.unsealed = b.charges[n], saidCharge
	b.answers(charge{path: c.path, key: c.askedAs()})
	b.say("  %s %s at %s: charge %d made", c.what, c.path, c.desk, n)
	return fmt.Sprint(len(b.older) + n), nil
}

// giveBack is a request to give back what of names when it is asked. key is its key at the
// provider that got it, "" for a request without one: it is always a new one there.
func (b *wordBank) giveBack(key, path string, of func() []*charge) (string, error) {
	x := b.r.Intn(100)
	if b.refundSays != nil {
		x, b.refundSays = *b.refundSays, nil
	} else if len(b.refundsSay) > 0 {
		x, b.refundsSay = b.refundsSay[0], b.refundsSay[1:]
	}
	again := b.refunds[key]
	if again && x == refundRefused && b.heard[key] { // this bank has nothing to give back any more
		b.say("  refund of %s: refused, since it is back", path)
		return "", errNo
	}
	if b.refused[key] {
		b.say("  refund of %s: refused, as before", path)
		return "", errNo
	}
	switch {
	case b.calm, b.strict && x < 66:
		x = 0
	case b.strict:
		x = 99
	}
	switch {
	case x >= 88 && !again:
		b.say("  refund of %s: refused", path)
		b.refused[key] = b.undos && key != ""
		settledBy := ""
		if now := b.current(path); len(now) == 1 && now[0].path == path {
			settledBy = now[0].askedAs()
		}
		b.doubtUntil(path, aRefusedRefund, settledBy)
		return "", errNo
	case !again && (x >= 84 || b.mute && x >= 56 && x < 78):
		b.say("  refund of %s: not made, and no answer", path)
		for _, c := range of() {
			c.mute = c.mute || c.path == path
		}
		return "", b.lose(path, "")
	}
	if !again {
		b.refunds[key] = key != ""
		now := of()
		if len(now) == 0 { // whoever got no answer before pays the same money once more now
			now = b.owed[path]
		}
		b.owed[path] = now
		for _, c := range now {
			c.back++
			b.say("  refund of %s: charge %d is back", path, slices.Index(b.charges, c))
		}
	}
	if x >= 78 || b.drops && x >= 60 {
		b.say("  refund of %s: made, and no answer", path)
		return "", b.lose(path, "")
	}
	b.refunded, b.paid, b.unsealed = path, b.owed[path], saidRefund
	delete(b.owed, path)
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
	if n < len(b.older) {
		return b.older[n]
	}
	return b.charges[n-len(b.older)]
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
	if id == "" {
		return errors.New("there is no charge to give back: the call only looked")
	}
	c := u.bank.charge(id)
	u.bank.isUndone = true
	if other := u.bank.beside; other != nil {
		u.bank.beside = nil
		other()
	}
	before := c.back
	_, err := u.bank.giveBack(callKey(ctx), c.path+" by undo", func() []*charge { return []*charge{c} })
	c.byUndo = c.byUndo || c.back > before // the order may have given it back before
	return err
}

// pathOf is the path that a name of undo or of Standings speaks of.
func pathOf(name string) string { return agree.PathOf(name) }

// isNamed reports whether undo names the charge with one of the names: its call or the
// body of its plain job, of whichever attempt, or a generation that was pruned.
func (c *charge) isNamed(names []string) bool {
	return slices.ContainsFunc(names, func(name string) bool {
		at := pathOf(name)
		if agree.IsAttempt(name[strings.LastIndex(name, "/")+1:]) { // a pruned generation, with all below it
			return at == "" || strings.HasPrefix(c.path, at+"/")
		}
		if older := olderCall.FindStringSubmatch(name); older != nil && slices.Contains(c.at, "a"+older[1]+"/"+at) {
			return true // the call that asked for it then, wherever it is now
		}
		return c.path == at
	})
}

// note says what the last request at the place came to.
func (b *wordBank) note(place string, c *charge) {
	if b.asked == nil {
		b.asked = map[string]*charge{}
	}
	b.asked[place] = c
}

// isNamed reports whether undo names the charge. A reset keeps the calls before the one that it
// begins at, and the next attempt asks nothing there: the name of its call is that of what the last
// attempt asked that did.
func (b *wordBank) isNamed(c *charge, names []string) bool {
	return c.isNamed(names) || slices.ContainsFunc(names, func(name string) bool {
		older := olderCall.FindStringSubmatch(name)
		if older == nil {
			return false
		}
		attempt, err := strconv.Atoi(older[1])
		for ; err == nil && attempt > 0; attempt-- {
			if o, ok := b.asked[attemptPath(attempt, pathOf(name))]; ok {
				return o == c
			}
		}
		return false
	})
}

// olderCall is the name of a call of an older attempt.
var olderCall = regexp.MustCompile(`(?:^|/)a([0-9]+)/[^/]+$`)

func attemptPath(attempt int, path string) string { return fmt.Sprintf("a%d/%s", attempt, path) }
