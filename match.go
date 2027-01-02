package workflow

import (
	"bytes"
	"cmp"
	"crypto/sha256"
	"encoding"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"reflect"
	"slices"
	"strconv"
	"strings"
	"unicode/utf16"
	"unicode/utf8"

	"github.com/ubgo/workflow/journal"
)

// The exact-match rule. A waiting run's saved history must match the code's
// calls exactly: the same key, kind, identity (which action, signal or child
// flow) and canonical input. A call with no record runs only once every saved
// record of the run was reached in this pass, since only then is it a call the
// run has not made yet. Anything else stops the run as changed and names the
// first difference; nothing is guessed and nothing runs twice.

// call is what a saved call is, for the match.
type call struct {
	id    string
	kind  journal.Kind
	what  string       // the identity: an action, signal or child flow; "" where a call has none
	canon []byte       // the canonical input; nil where a call has none
	in    reflect.Type // of the input
	looks bool         // the code says now that it changes nothing outside the run
	keyed bool         // the code says now that it sends its key
}

// match is a call's place in the history.
type match struct {
	sc    *scope
	key   string // the position
	hash  string // a new call's: of the input, for the keys handed outside
	n     int    // equal requests made before
	fp    string // the fingerprint a new record saves
	bad   error  // the codec could not hash the input: the call fails with nothing sent
	rec   journal.Record
	found bool
}

const howToBump = "the history must match the code exactly: raise the flow's Version and keep the old body for waiting runs"

// resolveCall finds a call's record, or decides that the call is new and may run.
// It returns an error only in a goroutine the pass did not start; in the
// pass's own, a fault or a park unwinds.
//
// Its stages are in this order for a reason: a call the pass does not take
// (admit) leaves no trace in what the pass counts; a call is new only once every
// saved record was reached (place); and an input is hashed under this host's
// key only for a call that has no record to compare it with.
func resolveCall(ctx Ctx, c call) (match, error) {
	sc, err := admit(ctx, c)
	if err != nil {
		return match{}, err
	}
	p := sc.p
	m, err := p.place(ctx, sc, c)
	if err != nil {
		return m, err
	}
	if m.found {
		if err := p.sameCall(m, c); err != nil {
			return m, p.halt(err)
		}
		if err := p.sameLink(m.rec, c, compensates(ctx)); err != nil {
			return m, p.halt(err)
		}
	} else if p.req.Replay { // the code needs more than the history holds
		return m, p.halt(&journal.ReplayEnd{Key: m.key, Kind: c.kind})
	}
	// New, or a call that goes on and whose input could not be hashed yet. One that failed
	// for that is over, and needs no hash.
	if c.canon != nil && m.rec.InputFP == "" && !m.rec.Finished() && !p.req.Replay {
		return p.hashInput(m, c)
	}
	return m, nil
}

// admit reports whether this goroutine may make the call now, and marks the
// body as a flow. A pass that is stopping says so before anything is said of
// the call itself: what is wrong with it then does not decide the run's end.
func admit(ctx Ctx, c call) (*scope, error) {
	if sc, ok := scopeIn(ctx); ok {
		sc.reportStrayCall() // before any answer that the run is stopping, or over
	}
	sc, err := scopeOf(ctx)
	if err != nil {
		return nil, err
	}
	p := sc.p
	switch {
	case p.fault.Load() != nil || p.unwinding(sc):
		return nil, p.halt(nil) // the run is stopping: this call never runs
	case p.interrupted() != nil:
		return nil, p.halt(p.interrupted())
	}
	if err := sc.checkGoroutine(); err != nil {
		return nil, err
	}
	if err := sc.checkBusy(); err != nil {
		return nil, err
	}
	if err := validID("id", c.id); err != nil {
		return nil, p.halt(err)
	}
	if sc.branch && c.kind != journal.KindDo && c.kind != journal.KindRun && c.kind != journal.KindEvent {
		return nil, p.halt(fmt.Errorf("%w: %s %s inside a Go branch, which runs Do, Run and Event only: work that waits runs in a child run", ErrMisuse, c.kind, c.id))
	}
	if c.kind != journal.KindEvent {
		if err := p.becomeFlow(string(c.kind) + " " + c.id); err != nil {
			return nil, err
		}
	}
	return sc, nil
}

// place gives the call its position and finds the record there. One with no
// record waits here until the pass's other goroutines reached every saved
// record, and is refused when the history is full.
func (p *pass) place(ctx Ctx, sc *scope, c call) (match, error) {
	m := match{sc: sc}
	content := ""
	if c.canon != nil { // never saved, so this process's own hash does
		content = fmt.Sprintf("%s %s %x", c.kind, c.id, sha256.Sum256(c.canon))
	}
	p.mu.Lock()
	var ok bool
	if m.key, m.n, ok = p.history.position(c, sc.branch, content); !ok {
		p.mu.Unlock()
		return m, p.halt(fmt.Errorf("%w: id %s is used twice, and a Run id or an id inside a Go branch is unique in a generation: add the unit's own name to it, never an index into a list", ErrMisuse, c.id))
	}
	p.crew.move()
	m.rec, m.found = p.history.recs[m.key]
	if m.found {
		if p.history.reach(m.key) {
			p.crew.cond.Broadcast() // the new calls that wait for the last record go on
		}
	} else if !p.history.isAllReached() {
		p.mu.Unlock()
		p.crew.runBranches() // where branches are forced to run one at a time, now is their turn
		p.mu.Lock()
		if !p.crew.awaitRecords(m.key) {
			p.mu.Unlock()
			return m, p.halt(p.interrupted())
		}
	}
	if !m.found {
		p.history.reach(m.key) // it has no record, so no call waits for it
	}
	if ref := (CallRef{
		run:    p.req.Run,
		key:    m.key,
		kind:   c.kind,
		undoes: compensates(ctx),
	}); c.kind == journal.KindDo || c.kind == journal.KindRun || c.kind == journal.KindCall || c.kind == journal.KindSpawn {
		sc.last = &ref
	}
	full := !m.found && p.history.isFull()
	p.mu.Unlock()

	if full {
		return m, p.halt(fmt.Errorf("workflow: call %s would grow the history past its limit (%d records, %d bytes of results), which every pass reads: run the work in child runs (Call, Spawn), or continue as new", m.key, p.history.limits.Records, p.history.limits.Bytes))
	}
	return m, nil
}

// hashInput gives a new call the hash and the fingerprint of its input. A codec
// that fails while the pass is being stopped, or that cannot work now, says
// nothing about the call; any other failure is the call's own (match.bad).
func (p *pass) hashInput(m match, c call) (match, error) {
	var err error
	if m.hash, err = hashUnder(p.store, p.codec, p.run.KeyHash, c.canon); err == nil {
		m.fp, err = fingerprint(p.store, p.codec, keyHashScheme(p.codec), c.canon)
	}
	if ie := p.interrupted(); err != nil && ie != nil {
		return m, p.halt(ie)
	}
	if isGiveBack(err) {
		return m, p.halt(err)
	}
	m.bad = err
	return m, nil
}

// sameCall compares a found record with the call the code makes now. Another call
// is a *journal.ChangedCallError.
func (p *pass) sameCall(m match, c call) error {
	r := m.rec
	changed := func(format string, a ...any) error {
		return &journal.ChangedCallError{Key: m.key, Err: fmt.Errorf(format, a...)}
	}
	switch {
	case r.Kind != c.kind:
		return changed("%w: %s was saved as a %s, the code now makes a %s (%s)", ErrChanged, m.key, r.Kind, c.kind, howToBump)
	case r.Action != c.what:
		return changed("%w: %s was saved as %s, the code now calls %s (%s)", ErrChanged, m.key, quoteOr(r.Action, "(none)"), quoteOr(c.what, "(none)"), howToBump)
	case c.canon == nil, r.InputFP == "": // "": nothing was sent for it yet
		return nil
	}
	fp, err := fingerprint(p.store, p.codec, schemeOf(r.InputFP), c.canon)
	if err != nil {
		return p.unreadable(err, changed("%s was saved under a hash this host cannot make: %w", m.key, err))
	}
	if fp == r.InputFP {
		return nil
	}
	return changed("%w: %s was saved with another input (%s) (%s)%s", ErrChanged, m.key, p.changedFields(r, c), howToBump, p.duplicateWarning(r))
}

// sameLink refuses a call in flight that the code now says undoes another call than the
// one it was saved with, or none: it would end with the old link, which undo and every
// reset read. One that is over keeps its link, whatever the code says, and the link of one
// that only looked says nothing as long as it only looks now too. One that gives something
// back and only looks now is refused with the same link: a look that is done would count as
// a refund that is, and an earlier try may have been refused. Nor is one sent again that
// sends its key no more, unless no try sent anything: the provider could not tell it from
// another one. In a run that gives something back for a run above, each call does.
func (p *pass) sameLink(r journal.Record, c call, undoes string) error {
	links := r.Kind == journal.KindDo || r.Kind == journal.KindRun || r.Kind == journal.KindCall
	gives := (r.Compensates != "" || p.run.GivesBack) && !r.OnlyLooks()
	unsent := c.canon != nil && r.Canon == nil || isUnsentSoFar(r)
	of := cmp.Or(r.Compensates, "something for a run above")
	switch {
	case !links || r.Finished() || r.OnlyLooks() && c.looks:
		return nil
	case gives && c.looks && !unsent:
		return &journal.ChangedCallError{Key: r.Key, Err: fmt.Errorf("%w: %s runs, and was saved as one that gives back %s, the code now says that it changes nothing (%s)",
			ErrChanged, r.Key, of, howToBump)}
	case r.Compensates != undoes:
		return &journal.ChangedCallError{Key: r.Key, Err: fmt.Errorf("%w: %s runs, and was saved as one that gives back %s, the code now says %s (%s)",
			ErrChanged, r.Key, cmp.Or(r.Compensates, "nothing"), cmp.Or(undoes, "nothing"), howToBump)}
	case gives && r.Keyed && !c.keyed && !c.looks && !unsent:
		return &journal.ChangedCallError{Key: r.Key, Err: fmt.Errorf("%w: %s runs, gives back %s, and may have done it: %s now sends the same request without its key, since its action is not Keyed any more, and the provider could do it twice (%s)",
			ErrChanged, r.Key, of, r.Key, howToBump)}
	}
	return nil
}

// duplicateWarning warns that another input is another request: made again by a
// reset, the call has a new key, and nothing dedupes it against the one that
// acted or may have. A replay resets nothing, so it says nothing.
func (p *pass) duplicateWarning(r journal.Record) string {
	if p.req.Replay || r.Kind != journal.KindDo || r.ReadOnly || r.NoEffect {
		return ""
	}
	how := "was done"
	switch {
	case r.Declined(), isUnsentSoFar(r):
		return ""
	case r.Unknown():
		how = "may have been done"
	}
	return "; the saved request " + how + ": unless the flow still makes that request at another place, a reset, where one is allowed, sends this one beside it, under a new key: look at the provider first"
}

// changedFields names the fields of an input that changed, for the message only. The
// message is saved in plain, so under a codec only names the type itself has
// are shown: the keys of a map are data.
func (p *pass) changedFields(r journal.Record, c call) string {
	var was json.RawMessage
	if r.Canon == nil || p.open(r.Codec, r.Key, journal.PayloadInput, r.Canon, &was) != nil {
		return "the value changed"
	}
	a, b := objectOf(was), objectOf(c.canon)
	if a == nil || b == nil {
		return "the value changed"
	}
	var names []string
	for k, v := range a {
		if w, ok := b[k]; !ok || !bytes.Equal(v, w) {
			names = append(names, k)
		}
	}
	for k := range b {
		if _, ok := a[k]; !ok {
			names = append(names, k)
		}
	}
	slices.Sort(names)
	if p.codec.Name() != journal.JSONCodec || r.Codec != journal.JSONCodec {
		known := fieldNames(c.in)
		if names = slices.DeleteFunc(names, func(n string) bool { return !known[n] }); len(names) == 0 {
			return "the value changed"
		}
	}
	return "fields " + strings.Join(names, ", ")
}

func objectOf(b []byte) map[string]json.RawMessage {
	var m map[string]json.RawMessage
	if unmarshal(b, &m) != nil {
		return nil
	}
	return m
}

// becomeFlow marks the body as a flow at its first call that runs or waits. A
// body that already acted as a job's one call may not become one.
func (p *pass) becomeFlow(what string) error {
	p.mu.Lock()
	used := p.jobUse
	if used == "" && p.flowCall == "" {
		p.flowCall = what
	}
	p.mu.Unlock()
	if used != "" {
		return p.halt(fmt.Errorf("%w: %s after the body called %s outside a call: that belongs to a plain job; make it inside a Do or Run", ErrMisuse, what, used))
	}
	return nil
}

// canonical is an input as the journal compares it: the plain value encoded by
// encoding/json, then put in one form, with object keys sorted, no space, and
// every number kept as the digits written. A value that does not encode, or
// holds a string that is not valid UTF-8, is ErrMisuse: every bad byte would
// be saved as U+FFFD, so two different strings would read as one input. So is raw
// JSON with half of a surrogate pair, which the decoder changes in the same way.
func canonical(v any) ([]byte, error) {
	if err := refuseSecret(v); err != nil {
		return nil, err
	}
	b, err := marshal(v)
	if err != nil {
		return nil, fmt.Errorf("%w: a %T does not encode as an input: %w", ErrMisuse, v, err)
	}
	if hasBadUTF8(v, b) {
		return nil, fmt.Errorf("%w: a string in the input is not valid UTF-8 (put binary in a []byte)", ErrMisuse)
	}
	if half := halfPair(b); half != "" {
		return nil, fmt.Errorf("%w: a string in the raw JSON of the input holds %s, half of a character: cut the text between two characters", ErrMisuse, half)
	}
	return canonicalJSON(b)
}

// halfPair is the first \u escape of the JSON that is half of a surrogate pair without its
// other half, such as JavaScript writes for a text cut in the middle of an emoji; "" for
// none. encoding/json writes none for a Go string, so only raw JSON can hold one.
func halfPair(enc []byte) string {
	const size = len(`\u0000`)
	unit := func(at int) rune { // of the escape that begins there
		if at+size > len(enc) || enc[at] != '\\' || enc[at+1] != 'u' {
			return 0
		}
		n, err := strconv.ParseUint(string(enc[at+2:at+size]), 16, 16)
		if err != nil {
			return 0
		}
		return rune(n)
	}
	for at := 0; ; {
		next := bytes.IndexByte(enc[at:], '\\')
		if next < 0 || at+next+1 >= len(enc) {
			return ""
		}
		at += next
		switch r := unit(at); {
		case !utf16.IsSurrogate(r):
			at += 2 // past the escaped character, which may be a backslash
		case utf16.DecodeRune(r, unit(at+size)) != utf8.RuneError:
			at += 2 * size
		default:
			return string(enc[at : at+size])
		}
	}
}

func canonicalJSON(b []byte) ([]byte, error) {
	d := json.NewDecoder(bytes.NewReader(b))
	d.UseNumber()
	var x any
	if err := d.Decode(&x); err != nil {
		return nil, err
	}
	if _, err := d.Token(); !errors.Is(err, io.EOF) {
		return nil, errors.New("more than one JSON value")
	}
	return marshal(x)
}

// hasBadUTF8 reports a string that is not valid UTF-8 anywhere in v, or in the
// raw JSON it holds, which passes into enc as it is. The walk runs only when the
// encoded form holds the replacement character. A type with a MarshalJSON of its own may
// be refused then though it writes clean text: its fields are looked at, since nothing
// says what it did with them.
func hasBadUTF8(v any, enc []byte) bool {
	if !utf8.Valid(enc) {
		return true
	}
	if !bytes.Contains(enc, []byte("\uFFFD")) && !bytes.Contains(enc, []byte(`\ufffd`)) {
		return false
	}
	return badUTF8(reflect.ValueOf(v), walkPath{})
}

func badUTF8(v reflect.Value, way walkPath) bool {
	if !v.IsValid() || v.Kind() == reflect.Pointer && v.IsNil() {
		return false
	}
	if text, ok := textOf(v); ok {
		return !utf8.Valid(text)
	}
	leave, ok := way.enter(v)
	if !ok {
		return false
	}
	defer leave()
	switch v.Kind() {
	case reflect.String:
		return !utf8.ValidString(v.String())
	case reflect.Pointer, reflect.Interface:
		return badUTF8(v.Elem(), way)
	case reflect.Struct:
		for _, f := range structOf(v.Type()).fields { // those of an embedded struct too, without its methods
			if badUTF8(f.valueIn(v), way) {
				return true
			}
		}
	case reflect.Slice, reflect.Array:
		if e := v.Type().Elem(); e.Kind() == reflect.Uint8 && !writesItself(e, true) {
			return false
		}
		for i := range v.Len() {
			if badUTF8(v.Index(i), way) {
				return true
			}
		}
	case reflect.Map:
		for it := v.MapRange(); it.Next(); {
			if badKey(it.Key()) || badUTF8(it.Value(), way) {
				return true
			}
		}
	}
	return false
}

// badKey is badUTF8 of the key of a map. json writes one of kind string as it is, and of
// any other it asks MarshalText alone, also when the type has a MarshalJSON. A key with
// neither is a number.
func badKey(k reflect.Value) bool {
	if k.Kind() == reflect.String {
		return !utf8.ValidString(k.String())
	}
	if !k.CanInterface() || k.Kind() == reflect.Pointer && k.IsNil() {
		return false
	}
	m, ok := k.Interface().(encoding.TextMarshaler)
	if !ok {
		return false
	}
	text, err := m.MarshalText()
	return err == nil && !utf8.Valid(text)
}

// textOf is what the value's own MarshalText writes, when that is what encoding/json asks:
// a MarshalJSON goes before it. A type may write any bytes there, whatever it holds.
func textOf(v reflect.Value) ([]byte, bool) {
	if !v.CanInterface() || !writesItself(v.Type(), v.CanAddr()) {
		return nil, false
	}
	x := v.Interface()
	if v.CanAddr() && v.Kind() != reflect.Pointer { // its methods hold those of the value
		x = v.Addr().Interface()
	}
	if _, ok := x.(json.Marshaler); ok {
		return nil, false
	}
	m, ok := x.(encoding.TextMarshaler)
	if !ok {
		return nil, false
	}
	text, err := m.MarshalText()
	return text, err == nil
}

// encodeResult is a result as it is saved: plain JSON, no secret in it, and no
// string that JSON would change without a word, such as an id with a byte that is
// not UTF-8. Half of a surrogate pair in raw JSON is kept as it was sent, where an input
// with one is refused: the work was done, and a refusal would lose its answer. A
// json.RawMessage reads it back as it was, and a string has U+FFFD in its place.
func encodeResult(v any) ([]byte, error) {
	if err := refuseSecret(v); err != nil {
		return nil, err
	}
	b, err := marshal(v)
	if err != nil {
		return nil, fmt.Errorf("a %T does not encode: %w", v, err)
	}
	if hasBadUTF8(v, b) {
		return nil, fmt.Errorf("a %T holds text that is not valid UTF-8 (put binary in a []byte)", v)
	}
	return b, nil
}

func quoteOr(s, or string) string {
	if s == "" {
		return or
	}
	return strconv.Quote(s)
}

// checkAllOwedMade reports what earlier attempts gave back, or may have, on a path that
// does not give it back again: the run would end as if the effect stood (p.mu
// held). A run below a compensation makes again all it did before, else it would
// end as if it had given back what nobody knows about, and its next generation
// would give it back under another key.
func (p *pass) checkAllOwedMade() error {
	for _, o := range p.run.Owed {
		if p.isMade(o, "") {
			continue
		}
		if o.Effect == "" {
			return owedError(o, "the code would now end without it")
		}
		return owedError(o, "the code would now end as if "+o.Effect+" stood")
	}
	return nil
}

// isMade reports whether this attempt made an owed call again, by another call than the one
// whose key is but (p.mu held).
func (p *pass) isMade(o journal.OwedCall, but string) bool {
	if o.Key == journal.FromBody { // the body that did it runs again, unless it is a flow now
		return p.flowCall == "" && p.body.read.Load()
	}
	return p.history.hasMade(o, but)
}

// isMadeBy reports whether call r makes the owed call o again, so that nothing of it can
// happen twice: the same request under the same key, for a Do sent by the same action, since
// another one may be another provider that never saw the key. A call that ended unsent counts
// too: the flow asked for the same, and the error it got names the older work.
func isMadeBy(o journal.OwedCall, r journal.Record) bool {
	if o.Request == "" || cmp.Or(r.Request, r.Meant) != o.Request || r.Kind != o.Kind || r.OnlyLooks() {
		return false
	}
	return r.Kind != journal.KindDo || r.Action == o.Action && (r.Keyed || !o.Keyed)
}

// whyNotMade says how call r, whose key is key, differs from the owed calls.
func whyNotMade(owed []journal.OwedCall, key string, r journal.Record) string {
	for _, o := range owed {
		switch {
		case r.Kind != journal.KindDo || r.Kind != o.Kind || r.Request != o.Request:
		case r.Action != o.Action:
			return fmt.Sprintf("%s now sends the same request with action %s, where it was %s", key, r.Action, o.Action)
		default:
			return key + " now sends the same request without its key: its action is not Keyed any more"
		}
	}
	return key + " now asks for something else"
}

func owedError(o journal.OwedCall, what string) error {
	of := "what " + o.Effect + " did"
	if o.Effect == "" {
		of = "something for a run above"
	}
	return fmt.Errorf("%w: %s of attempt %d gave back %s, or may have, and %s: a compensation is made again as it was, or not at all, so fix the code or its input (an action with a new name keeps the old one for this run), or start a new run once the provider shows what was given back", journal.ErrUnsettled, o.Key, o.Attempt, of, what)
}

// checkOwed refuses a call that gives something back beside what an earlier attempt
// gave back, or may have, while that is not made again yet: a refund of 85 beside
// one of 90 nobody knows about, or the same one sent by another action (p.mu held). asks
// are the calls it makes, which count as they are now and not as they were saved.
func (p *pass) checkOwed(key, undoes string, asks ...journal.Record) error {
	mine := func(o journal.OwedCall) bool { return o.Effect == "" || o.Effect == undoes }
	left := slices.DeleteFunc(slices.Clone(p.run.Owed), func(o journal.OwedCall) bool {
		return !mine(o) || p.isMade(o, key) || slices.ContainsFunc(asks, func(r journal.Record) bool { return isMadeBy(o, r) })
	})
	if len(left) == 0 {
		return nil
	}
	for _, a := range asks {
		if !slices.ContainsFunc(p.run.Owed, func(o journal.OwedCall) bool { return mine(o) && isMadeBy(o, a) }) {
			p.ending.unmade = true
			return owedError(left[0], whyNotMade(left, key, a))
		}
	}
	return nil
}
