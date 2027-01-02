package lives

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"math"
	"slices"
	"strings"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/codec"
	"github.com/ubgo/workflow/journal"
	"github.com/ubgo/workflow/undo"
)

// Where the codec fails in an attempt.
const (
	onInput        = "the input of a charge"
	onResult       = "the result of a charge" // the money moved
	onRead         = "a saved result that is read"
	onRefundInput  = "the input of a refund"
	onRefundResult = "the result of a refund" // the money is back
	onChildInput   = "the input of a child"
	onChildEnd     = "the end of a child" // which paid
	onTaken        = "what a child left, as its caller saves it"
)

// trouble is what the codec cannot do in an attempt. The zero value is none.
type trouble struct {
	at      string
	forGood bool // it fails every time, and not once or twice
}

func (t trouble) String() string {
	if t.forGood {
		return "for good, at " + t.at
	}
	return "for a while, at " + t.at
}

// allTroubles are all that one attempt may have, and none.
func allTroubles() []trouble {
	out := []trouble{{}}
	for _, at := range []string{onInput, onResult, onRead, onRefundInput, onRefundResult, onChildInput, onChildEnd, onTaken} {
		out = append(out, trouble{at: at}, trouble{at: at, forGood: true})
	}
	return out
}

// What becomes of the keys of the codec between the first two attempts.
const (
	keysStay    = ""
	keysChange  = "the keys changed"
	keysMissing = "the old keys were missing" // the first process that comes has the new ones alone
)

var codecStories = append(troubleStories(), keysChange, keysMissing,
	"the codec fails in an undo", "undo names a charge that nobody can read", "undo waits for a key service that is away")

func troubleStories() (out []string) {
	for _, t := range allTroubles()[1:] {
		out = append(out, "the codec fails "+t.String())
	}
	return out
}

// codecs is the codec of a life, and what the seed names of it. It fails by count and never by time.
type codecs struct {
	m         *wordLife
	of        map[int]trouble // by attempt
	keys      string          // what becomes of them
	isQuiet   bool            // it never fails; only its keys change
	isUnkeyed bool            // the charge sends no key
	isSecond  bool            // the first reset begins at the call after the charge
	attempt   int             // the one that runs now
	left      int             // how often the trouble of it still comes
	ring      int             // how many keys there were so far
	lacks     bool            // the process has the newest of them alone
	now       journal.Codec   // with the keys that the process has
	closed    error           // nothing opens now, and why
	undoing   int             // the payload that an undo seals next and cannot, counted down; 0 for none
	inUndo    error           // what that one fails with
	isHit     bool            // an undo met it
	stray     *stray          // of a mixed order, nil in other groups
	plays     bool            // an attempt runs; a question about the order meets no trouble of it
}

// away is the error of a key service that does not answer now.
type away struct{}

func (away) Error() string   { return "the key service is away" }
func (away) Temporary() bool { return true }

const flowOfPay = "flow-s1" // the child that pays

var errRefused = errors.New("the key service refuses this payload")

// codecTroubles makes the order a charge, or a child that pays, and a second charge after it.
// The seeds go through every pair of what the codec cannot do in the first two attempts, with
// keys that stay, change or are missing, and with a reset from the first call or the second.
// That makes 1734 orders.
func (m *wordLife) codecTroubles(seed int64) {
	all := allTroubles()
	draw := seedDraw(spread(seed, int64(len(all)*len(all)*3*2)))
	c := &codecs{m: m, ring: 1}
	c.of = map[int]trouble{1: all[draw(len(all))], 2: all[draw(len(all))]}
	c.keys = []string{keysStay, keysChange, keysMissing}[draw(3)]
	c.isSecond = draw(2) == 1
	c.load()
	m.isScripted, m.codecs = true, c

	has := func(places ...string) bool {
		return slices.Contains(places, c.of[1].at) || slices.Contains(places, c.of[2].at)
	}
	b := m.top
	b.job, b.end, b.sold = false, "no", false
	if m.r.Intn(2) == 0 { // the second attempt mostly comes to a later generation then
		b.next = nil
	}
	pays := wordStep{id: "s1", what: pick(m.r, stepKeyed, stepKeyed, stepUnkeyed), retry: m.r.Intn(2) == 0}
	c.isUnkeyed = pays.what == stepUnkeyed
	if has(onChildInput, onChildEnd, onTaken) || m.r.Intn(4) == 0 {
		pays = wordStep{id: "s1", what: stepChild, kid: &wordBody{name: flowOfPay, steps: []wordStep{pays}, end: pick(m.r, "done", "done", "no")}}
		pays.kid.steps[0].id = "pay"
	}
	pays.back, pays.goesOn = has(onRefundInput, onRefundResult) || m.r.Intn(2) == 0, m.r.Intn(3) > 0
	b.steps = []wordStep{pays, {id: "after", what: stepKeyed, back: m.r.Intn(3) == 0, goesOn: m.r.Intn(2) == 0}}
	m.say("codec: %v, then %v, %q, from the second call %v", c.of[1], c.of[2], c.keys, c.isSecond)
}

// load makes the codec with the keys that the process has.
func (c *codecs) load() {
	var k codec.Keys
	for i := c.ring; i > 0; i-- {
		if i < c.ring && c.lacks {
			break
		}
		k.Seal = append(k.Seal, codec.Key{ID: fmt.Sprintf("seal-%d", i), Secret: bytes.Repeat([]byte{byte(i)}, 32)})
		k.Hash = append(k.Hash, codec.Key{ID: fmt.Sprintf("hash-%d", i), Secret: bytes.Repeat([]byte{byte(100 + i)}, 32)})
	}
	now, err := codec.Encrypted(codec.JSON(), k)
	if err != nil {
		c.m.Fatal(err)
	}
	c.now = now
}

// begins is told of each pass of the order.
func (c *codecs) begins(at place) {
	if c == nil || at.path != "" {
		return
	}
	c.stray.begins(at.attempt)
	if c.isQuiet || at.attempt == c.attempt {
		return
	}
	c.attempt = at.attempt
	t, ok := c.of[at.attempt]
	if !ok {
		t = pick(c.m.r, allTroubles()...)
		c.of[at.attempt] = t
	}
	if c.left = 1 + c.m.r.Intn(2); t.forGood {
		c.left = math.MaxInt
	}
}

// changeKeys comes before the second attempt.
func (c *codecs) changeKeys() {
	if c == nil || c.keys == keysStay || c.ring > 1 {
		return
	}
	c.ring, c.lacks = 2, c.keys == keysMissing
	c.load()
	c.m.count[c.keys]++
	if c.m.mixed != nil {
		c.m.count[mixedKeys]++
	}
	c.m.say("%s", c.keys)
}

// comesBack reports whether the order was given back since the codec could not work. The next
// process has all keys.
func (c *codecs) comesBack(err error) bool {
	var missing *journal.MissingKeyError
	if c == nil || errors.Is(err, errDied) || !journal.Temporary(err) && !errors.As(err, &missing) {
		return false
	}
	c.m.say("the order is given back: %v", err)
	if c.lacks {
		c.lacks = false
		c.load()
	}
	return true
}

// isMended reports whether the order stopped at a payload that did not open. What it says then
// is held to the bank, and after that somebody mends the codec.
func (c *codecs) isMended(err error) bool {
	if c == nil || c.of[c.attempt] != (trouble{onRead, true}) || c.left == 0 || c.left == math.MaxInt ||
		!errors.Is(err, workflow.ErrChanged) && !errors.Is(err, workflow.ErrWaiting) {
		return false
	}
	c.m.say("the order stops at what does not open: %v", err)
	c.left = 0
	c.m.holdHistory()
	return true
}

// placeOf is where a payload belongs.
func (c *codecs) placeOf(info journal.CodecInfo, seals bool) string {
	isOrders, isInput := info.Run == c.m.id, info.Payload == journal.PayloadInput
	first := c.m.top.steps[0]
	charge := isOrders && first.kid == nil && info.Key == "s1#0" || info.Key == "pay#0"
	switch {
	case !seals:
		if !isInput && (isOrders && info.Key == "s1#0" || info.Flow == flowOfPay && info.Key == "") {
			return onRead
		}
	case charge && isInput:
		return onInput
	case charge:
		return onResult
	case info.Key == "s1-back#0" && isInput:
		return onRefundInput
	case info.Key == "s1-back#0":
		return onRefundResult
	case info.Key == "s1#0" && isInput:
		return onChildInput
	case info.Key == "s1#0":
		return onTaken
	case info.Flow == flowOfPay && info.Key == "" && !isInput:
		return onChildEnd
	}
	return ""
}

// fails is the error of the codec for a payload, nil when it works.
func (c *codecs) fails(info journal.CodecInfo, seals bool) error {
	if !seals && c.closed != nil {
		return c.closed
	}
	if info.Flow == undo.FlowName {
		if !seals || c.undoing == 0 {
			return nil
		}
		if c.undoing--; c.undoing > 0 {
			return nil
		}
		c.isHit = true
		c.m.count["the codec fails in an undo"]++
		c.m.say("  the codec fails in an undo, at the %s of %q: %v", info.Payload, info.Key, c.inUndo)
		return c.inUndo
	}
	if c.plays && c.stray != nil {
		return c.stray.fails(c.m, info, seals)
	}
	t := c.of[c.attempt]
	if at := c.placeOf(info, seals); !c.plays || at == "" || at != t.at || c.left == 0 {
		return nil
	}
	c.left--
	c.m.count["the codec fails "+t.String()]++
	c.m.say("  the codec fails %v", t)
	switch t.at {
	case onResult:
		c.m.unheard()
	case onRefundResult:
		c.m.unheardRefund()
	}
	if t.forGood {
		return pick(c.m.r, errRefused, workflow.Permanent(errRefused)) // a codec knows nothing of the money, whatever its error is marked with
	}
	return pick[error](c.m.r, away{}, &journal.MissingKeyError{Need: journal.NeedCodec("another")})
}

const unheardAnswer = "an answer that could not be sealed"

// unheard notes that nobody hears the answer that the bank just gave to a charge.
func (b *wordBank) unheard() {
	b.answered.told = false
	b.lost[b.answered.path] = true
	b.doubtUntil(b.answered.path, unheardAnswer, b.answered.askedAs())
}

// unheardRefund does so for a refund: whoever makes it again under another key pays it twice.
func (b *wordBank) unheardRefund() {
	b.owed[b.refunded] = b.paid
	b.lost[b.refunded] = true
	b.doubt(b.refunded, unheardAnswer)
}

func (c *codecs) Name() string { return c.now.Name() }

func (c *codecs) Marshal(ctx context.Context, info journal.CodecInfo, v any) ([]byte, error) {
	if err := c.fails(info, true); err != nil {
		return nil, err
	}
	return c.now.Marshal(ctx, info, v)
}

func (c *codecs) Unmarshal(ctx context.Context, info journal.CodecInfo, b []byte, v any) error {
	if err := c.fails(info, false); err != nil {
		return err
	}
	return c.now.Unmarshal(ctx, info, b, v)
}

func (c *codecs) KeyHashID() string { return c.now.(journal.KeyHasher).KeyHashID() }

func (c *codecs) KeyHash(ctx context.Context, id string, b []byte) ([]byte, error) {
	return c.now.(journal.KeyHasher).KeyHash(ctx, id, b)
}

func (c *codecs) Holds(need string) bool { return c.now.(journal.KeyHolder).Holds(need) }

// playing says that an attempt of the order runs, until the func that it returns is called.
func (c *codecs) playing() (over func()) {
	if c == nil {
		return func() {}
	}
	c.plays, c.m.unsealed = true, ""
	return func() { c.plays = false }
}

// isOfOlder reports whether a refund went out for a call that failed and named what an older
// attempt did, though the provider tied the two by nothing: the call was never sent, or it has no
// key. The refund gave that back, and the history cannot be sure of it, so "maybe" is an honest
// word there. That it stands is not (holdGivenBack).
func (c *codecs) isOfOlder(err error) bool {
	if c == nil || err == nil || !strings.Contains(err.Error(), "an earlier attempt") {
		return false
	}
	return c.isUnkeyed || strings.Contains(err.Error(), "nothing was sent")
}

const backAsTold = "a flow gave back what a failed call told it of an earlier attempt"

// olderBack are the charges of earlier attempts at the path that are back.
func (m *wordLife) olderBack(at place, path string) (out []*charge) {
	for _, c := range m.charges {
		if c.back > 0 && (c.path == path || isBelow(c.path, path)) && (c.run != at.run || c.try < at.attempt) {
			out = append(out, c)
		}
	}
	return out
}

const heldBack = "Standings was asked about a charge that the flow gave back, with a link to its call"

// holdGivenBack holds Standings to what the life knows by itself: the flow was told of these charges,
// gave them back and linked that to its call. Nobody may say that one of them simply stands, for then
// undo gives it back once more.
func (m *wordLife) holdGivenBack(all []journal.Standing) {
	for _, s := range all {
		if s.Pruned || s.Live || s.Gone {
			continue
		}
		at := attemptPath(s.Attempt, pathOf(s.Path+"/"+s.Record.Key))
		for _, c := range m.linked {
			if c.run != s.Run || c.gen != s.Generation || !slices.Contains(c.at, at) {
				continue
			}
			if m.count[heldBack]++; s.Word == "" {
				m.lie("Standings says that a charge stands that the flow gave back, with a link to its call", "%s; it says %s", c.path, wordsOn(all))
				return
			}
		}
	}
}

// coded is the store with the codec of the life, if it has one.
func (m *wordLife) coded(st journal.InlineStore) journal.InlineStore {
	if m.moved != nil {
		return journal.WithCodec(st, m.moved)
	}
	if m.codecs == nil {
		return st
	}
	return journal.WithCodec(st, m.codecs)
}

// failsInUndo lets one of the payloads of the next undo fail, in every other undo.
func (c *codecs) failsInUndo() {
	if c == nil {
		return
	}
	c.isHit, c.undoing = false, 0
	if (!c.isQuiet || c.stray != nil) && c.m.r.Intn(2) == 0 {
		c.undoing, c.inUndo = 1+c.m.r.Intn(6), pick[error](c.m.r, away{}, errRefused, workflow.Permanent(errRefused))
	}
}

// cutUndo reports whether the last undo met such a payload.
func (c *codecs) cutUndo() bool {
	if c == nil {
		return false
	}
	c.undoing = 0
	return c.isHit
}

// holdUnread asks undo for its plan while no payload opens. It may refuse every charge then,
// and it still has to name each that stands.
func (m *wordLife) holdUnread(stand []*charge) {
	if m.codecs == nil || m.fault != "" {
		return
	}
	for _, why := range []error{away{}, errRefused} {
		m.codecs.closed = why
		names, err := m.namesOn(m.st, nil) // each question is one that nothing but the codec asks
		m.codecs.closed = nil
		var closed *undo.NotOpenedError
		switch isOutage := journal.Temporary(why); {
		case errors.As(err, &closed) && isOutage && journal.Temporary(err): // later it opens: no work for a person
			names = append(names, closed.Keys...)
			m.count["undo waits for a key service that is away"]++
		case err != nil:
			m.lie("undo cannot plan while nothing opens", "%v: %v", why, err)
			return
		}
		for _, c := range stand {
			if !m.isNamed(c, names) {
				m.lie("undo does not name a "+c.what+" that nobody can read", "charge %d of %s, and %v; it names %v", slices.Index(m.charges, c), c.path, why, names)
				return
			}
			m.count["undo names a charge that nobody can read"]++
		}
	}
}
