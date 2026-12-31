package workflow

import (
	"bytes"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"reflect"
	"slices"
	"strconv"
	"strings"
	"time"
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
	} else if p.req.Replay { // the code needs more than the history holds
		return m, p.halt(&journal.ReplayEnd{Key: m.key, Kind: c.kind})
	}
	if c.canon != nil && m.rec.InputFP == "" && !p.req.Replay { // new, or a call whose input could not be hashed yet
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
	count := ""
	if c.canon != nil { // never saved, so this process's own hash does
		count = fmt.Sprintf("%s %s %x", c.kind, c.id, sha256.Sum256(c.canon))
	}
	p.mu.Lock()
	n := p.counts[c.id]
	if n > 0 && (c.kind == journal.KindRun || sc.branch || p.branchIDs[c.id]) {
		p.mu.Unlock()
		return m, p.halt(fmt.Errorf("%w: id %s is used twice, and a Run id or an id inside a Go branch is unique in a generation: add the unit's own name to it, never an index into a list", ErrMisuse, c.id))
	}
	p.counts[c.id]++
	p.branchIDs[c.id] = p.branchIDs[c.id] || sc.branch
	if c.canon != nil {
		m.n = p.equal[count]
		p.equal[count]++
	}
	m.key = positionKey(c.id, n)
	p.moved = time.Now()
	m.rec, m.found = p.recs[m.key]
	if m.found {
		p.reach(m.key)
	} else if len(p.pending) > 0 {
		p.mu.Unlock()
		p.runBranches() // where branches are forced to run one at a time, now is their turn
		p.mu.Lock()
		if !p.awaitRecords(m.key) {
			p.mu.Unlock()
			return m, p.halt(p.interrupted())
		}
	}
	if !m.found {
		p.reach(m.key)
	}
	if ref := (CallRef{run: p.req.Run, key: m.key, attempt: p.run.Attempt, kind: c.kind, undoes: compensates(ctx)}); c.kind == journal.KindDo || c.kind == journal.KindRun || c.kind == journal.KindCall || c.kind == journal.KindSpawn {
		if m.found {
			ref.attempt = m.rec.Attempt
		}
		sc.last = &ref
	}
	full := !m.found && p.full()
	p.mu.Unlock()

	if full {
		return m, p.halt(fmt.Errorf("workflow: call %s would grow the history past its limit (%d records, %d bytes of results), which every pass reads: run the work in child runs (Call, Spawn), or continue as new", m.key, p.limits.Records, p.limits.Bytes))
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

// sameCall compares a found record with the call the code makes now.
func (p *pass) sameCall(m match, c call) error {
	r := m.rec
	switch {
	case r.Kind != c.kind:
		return fmt.Errorf("%w: %s was saved as a %s, the code now makes a %s (%s)", ErrChanged, m.key, r.Kind, c.kind, howToBump)
	case r.Action != c.what:
		return fmt.Errorf("%w: %s was saved as %s, the code now calls %s (%s)", ErrChanged, m.key, quoteOr(r.Action, "(none)"), quoteOr(c.what, "(none)"), howToBump)
	case c.canon == nil, r.InputFP == "": // "": nothing was sent for it yet
		return nil
	}
	fp, err := fingerprint(p.store, p.codec, schemeOf(r.InputFP), c.canon)
	if err != nil {
		return p.unreadable(err, fmt.Errorf("%s was saved under a hash this host cannot make: %w", m.key, err))
	}
	if fp == r.InputFP {
		return nil
	}
	return fmt.Errorf("%w: %s was saved with another input (%s) (%s)%s", ErrChanged, m.key, p.changedFields(r, c), howToBump, p.duplicateWarning(r))
}

// duplicateWarning warns that another input is another request (design 4.7): made
// again by a reset, the call has a new key, and nothing dedupes it against the
// one that acted or may have. A replay resets nothing, so it says nothing.
func (p *pass) duplicateWarning(r journal.Record) string {
	if p.req.Replay || r.Kind != journal.KindDo || r.ReadOnly || r.NoEffect {
		return ""
	}
	how := "was done"
	switch {
	case r.Declined():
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

// reach marks a record reached (p.mu held).
func (p *pass) reach(key string) {
	if !p.reached[key] {
		p.reached[key] = true
		p.order = append(p.order, key)
	}
	if p.pending[key] {
		delete(p.pending, key)
		if len(p.pending) == 0 {
			p.cond.Broadcast()
		}
	}
}

// awaitRecords holds a new call (p.mu held) until the pass's other goroutines
// reached every saved record. False: the caller unwinds instead, since the run
// stops as changed, is stopping, or was cancelled.
func (p *pass) awaitRecords(key string) bool {
	p.active--
	p.waiters++
	if p.waitKey == "" {
		p.waitKey = key
	}
	p.checkIdle()
	if p.waiters == 1 {
		go p.watchStall()
	}
	for len(p.pending) > 0 && p.fault.Load() == nil && p.base.Err() == nil {
		p.cond.Wait()
	}
	p.waiters--
	p.active++
	return len(p.pending) == 0 && p.fault.Load() == nil && p.base.Err() == nil
}

// checkIdle (p.mu held) stops the run as changed when a new call waits and no
// goroutine of the pass is left that could reach the records it waits for.
func (p *pass) checkIdle() {
	if p.waiters > 0 && p.active == 0 && len(p.pending) > 0 {
		p.setFaultLocked(p.unreachedError("new call " + p.waitKey + " while"))
	}
}

// watchStall stops the run as changed when a new call waits, no call is in
// flight and no goroutine made or finished one for the grace: a branch blocked
// on plain Go can then never reach its records, and the run would hold its
// lease for ever.
func (p *pass) watchStall() {
	tick := time.NewTicker(max(p.grace/20, time.Millisecond))
	defer tick.Stop()
	for range tick.C {
		p.mu.Lock()
		over := p.waiters == 0 || p.fault.Load() != nil || p.closed.Load()
		if !over && p.inflight.Load() == 0 && time.Since(p.moved) >= p.grace {
			// A branch that only computes looks the same as one that is stuck, and
			// then the code did not change (design 4.8): name that cause too.
			p.setFaultLocked(fmt.Errorf("%w; when the code did not change, a Go branch computed for longer than the grace: raise the grace and run it again, and for later runs put the long computation inside a Run, in a new version",
				p.unreachedError("new call "+p.waitKey+" waited "+p.grace.String()+" while no call ran and")))
			over = true
		}
		p.mu.Unlock()
		if over {
			return
		}
	}
}

// unreachedError names the earliest saved record the pass did not reach
// (p.mu held).
func (p *pass) unreachedError(what string) error {
	var first journal.Record
	for k := range p.pending {
		if r := p.recs[k]; first.Key == "" || r.Seq < first.Seq {
			first = r
		}
	}
	return fmt.Errorf("%w: %s saved call %s was not reached (%s)", ErrChanged, what, first.Key, howToBump)
}

// full reports whether the history is at its limit (p.mu held).
func (p *pass) full() bool {
	return len(p.recs) >= p.limits.Records || p.bytes >= p.limits.Bytes
}

// canonical is an input as the journal compares it: the plain value encoded by
// encoding/json, then put in one form, with object keys sorted, no space, and
// every number kept as the digits written. A value that does not encode, or
// holds a string that is not valid UTF-8, is ErrMisuse: every bad byte would
// be saved as U+FFFD, so two different strings would read as one input.
func canonical(v any) ([]byte, error) {
	if err := refuseSecret(v); err != nil {
		return nil, err
	}
	b, err := marshal(v)
	if err != nil {
		return nil, fmt.Errorf("%w: a %T does not encode as an input: %w", ErrMisuse, v, err)
	}
	if !utf8.Valid(b) || hasBadUTF8(v, b) { // raw JSON passes through Marshal as it is
		return nil, fmt.Errorf("%w: a string in the input is not valid UTF-8 (put binary in a []byte)", ErrMisuse)
	}
	return canonicalJSON(b)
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

// hasBadUTF8 reports a string that is not valid UTF-8 anywhere in v. The walk
// runs only when the encoded form holds the replacement character.
func hasBadUTF8(v any, enc []byte) bool {
	if !bytes.Contains(enc, []byte("\uFFFD")) && !bytes.Contains(enc, []byte(`\ufffd`)) {
		return false
	}
	return badUTF8(reflect.ValueOf(v), walkPath{})
}

func badUTF8(v reflect.Value, way walkPath) bool {
	if !v.IsValid() {
		return false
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
		return !v.IsNil() && badUTF8(v.Elem(), way)
	case reflect.Struct:
		for i := range v.NumField() {
			if savedField(v.Type().Field(i)) && badUTF8(v.Field(i), way) {
				return true
			}
		}
	case reflect.Slice, reflect.Array:
		if v.Type().Elem().Kind() == reflect.Uint8 {
			return false
		}
		for i := range v.Len() {
			if badUTF8(v.Index(i), way) {
				return true
			}
		}
	case reflect.Map:
		for it := v.MapRange(); it.Next(); {
			if badUTF8(it.Key(), way) || badUTF8(it.Value(), way) {
				return true
			}
		}
	}
	return false
}

// encodeResult is a result as it is saved: plain JSON, no secret in it.
func encodeResult(v any) ([]byte, error) {
	if err := refuseSecret(v); err != nil {
		return nil, err
	}
	b, err := marshal(v)
	if err != nil {
		return nil, fmt.Errorf("a %T does not encode: %w", v, err)
	}
	return b, nil
}

func quoteOr(s, or string) string {
	if s == "" {
		return or
	}
	return strconv.Quote(s)
}

// storeError is the store's or the host's failure during a pass
// (a dropped connection, a full disk). It is never the flow's: the pass ends
// with nothing settled and no try counted, and the run comes back.
type storeError struct{ err error }

func (e storeError) Error() string {
	return "workflow: the store failed during the pass: " + e.err.Error()
}
func (e storeError) Unwrap() error { return e.err }

// asStoreError keeps the contract's own errors and the lost lease, and marks
// anything else as the store's.
func asStoreError(err error) error {
	if isGiveBack(err) || errors.Is(err, journal.ErrLeaseLost) || errors.Is(err, ErrKeyConflict) || errors.Is(err, ErrMisuse) || errors.Is(err, ErrNotFound) {
		return err
	}
	return storeError{err}
}
