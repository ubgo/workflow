package journaltest

import (
	"context"
	"errors"
	"fmt"
	"regexp"
	"slices"
	"strings"

	"github.com/ubgo/workflow/journal"
)

// randomReset is an operator who resets from anywhere, with any options.
func (s *story) randomReset() {
	v := s.view(s.name)
	var points []string
	for _, r := range v.Records {
		if r.Kind != journal.KindSignal {
			points = append(points, r.Key)
		}
	}
	if len(points) == 0 {
		return
	}
	points = append(points, journal.FromStart)
	req := journal.ResetRequest{From: points[s.r.IntN(len(points))], KeepDone: s.r.IntN(4) == 0, DropSignals: s.r.IntN(12) == 0}
	for _, r := range v.Records { // the reset that would make a charge in a Run again, while nobody knows whether it was undone
		if strings.HasPrefix(r.Compensates, "hold-") && r.Unknown() && s.r.IntN(2) == 0 {
			req.From = r.Compensates
		}
	}
	if s.swaps && s.r.IntN(2) == 0 {
		req.KeepDone = true
	}
	if s.r.IntN(5) == 0 {
		names := points
		for _, p := range v.Past { // a call that only an earlier attempt made can be named too
			for _, r := range p.Records {
				if s.older && p.Instance == v.Instance && r.Kind == journal.KindDo && !slices.Contains(names, r.Key) {
					names = append(names, r.Key)
				}
			}
		}
		req.NextKey = []string{names[s.r.IntN(len(names))]}
		if !slices.Contains(points, req.NextKey[0]) {
			s.count["next key of an earlier attempt"]++
		}
		for _, r := range v.Records {
			if items := s.childrenOf(v, r); r.Key == req.NextKey[0] && r.Kind == journal.KindSpawn && len(items) > 0 {
				req.NextKey[0] += "/" + itemName(items[s.r.IntN(len(items))])
				s.count["item named"]++
			}
		}
	}
	for _, r := range v.Records { // a refund asked for once more, as another request
		if r.Compensates != "" && r.Request != "" && s.r.IntN(6) == 0 {
			req.From, req.NextKey = r.Key, []string{r.Key}
		}
	}
	stopped := v.Status == journal.RunFailed || v.Status == journal.RunChanged
	defer func() {
		if s.why != nil && stopped && s.r.IntN(3) == 0 {
			s.newOrder()
		}
	}()
	for s.reset(v, req) && s.r.IntN(3) == 0 { // and again, before anything ran
		v = s.view(s.name)
		req = journal.ResetRequest{From: journal.FromStart}
		for _, r := range v.Records {
			if r.Kind != journal.KindSignal && s.r.IntN(2) == 0 {
				req.From = r.Key
			}
		}
		if !slices.ContainsFunc(v.Records, func(r journal.Record) bool { return r.RunsOrWaits() }) {
			req.From = journal.FromBody
		}
	}
}

// recover is an operator who finishes a stopped run: from the call that
// failed, else from the start.
func (s *story) recover(v journal.View) {
	from := journal.FromStart
	switch {
	case v.Status == journal.RunFailed && v.Anchor != "":
		from = v.Anchor
	case !slices.ContainsFunc(v.Records, func(r journal.Record) bool { return r.RunsOrWaits() }):
		from = journal.FromBody
	}
	if s.reset(v, journal.ResetRequest{From: from}) || s.reset(v, journal.ResetRequest{From: journal.FromStart}) {
		return
	}
	if s.why == nil {
		s.die("a stopped run could not be reset from %s", from)
	}
	s.newOrder()
}

// newOrder gives a run up that went as far as it could, and starts another one.
// The operator knows only what the refusal lists: what stands is given back by
// hand, or accepted, and then the new run makes it a second time. An effect that
// the list forgot ends up twice at the bank.
func (s *story) newOrder() {
	how := "settled"
	if s.r.IntN(2) == 0 {
		how = "accepted"
	}
	if s.why.Run != journal.RunID(s.name) {
		s.die("the refusal is about run %s, not %s", s.why.Run, s.name)
	}
	if s.undoRun(s.view(s.name)) {
		how = "undone"
	}
	s.bank.mu.Lock()
	for _, e := range s.why.Effects {
		if e.Key == "" {
			continue
		}
		for id := range s.at(e) {
			switch {
			case e.State == journal.EffectGivenBack && !s.bank.undone[id]:
				s.die("the list says %s, and the bank says that %s stands", e, id)
			case s.bank.undone[id]:
			case how == "undone" && e.State == journal.EffectStands && s.bank.stands(id) && s.bank.isPlainDo(id):
				s.die("the run was undone, and %s of the list stands: %s", id, e)
			case how == "settled":
				s.bank.undone[id] = true
			default:
				s.bank.extra[s.bank.effects[id]]++
			}
		}
	}
	s.bank.mu.Unlock()
	s.note("new order, "+how, s.why.Error())
	s.given = append(s.given, s.name)
	s.name = fmt.Sprintf("r%d", len(s.given)+1)
	s.sent, s.resets = 0, 0
	s.dropped, s.why = false, nil
}

// undoRun gives back what a stopped run did, as package undo does, and reports whether it
// did: undo refuses where nobody knows what happened. A charge that it undoes though the
// run gave it back itself is given back twice.
func (s *story) undoRun(v journal.View) bool {
	s.Helper()
	if s.h.Undo == nil || s.bank.unclear == nil {
		return false
	}
	st := s.store
	if s.vault != nil {
		st = journal.WithCodec(st, s.vault)
	}
	refused, err := s.h.Undo(context.Background(), st, v.Run, func(action, effect string) error {
		s.bank.mu.Lock()
		defer s.bank.mu.Unlock()
		if action != "charge" {
			return nil
		}
		if s.bank.undone[effect] {
			s.bank.twice = effect + ", " + s.bank.effects[effect] + ", by the undo of " + string(v.Run)
		}
		s.bank.undone[effect] = true
		s.bank.did = append(s.bank.did, "undone: "+effect)
		return nil
	})
	switch {
	case refused:
		s.note("undo refused", err.Error())
		return false
	case err != nil && !errors.Is(err, errKeyService):
		s.die("undo of %s: %v", v.Run, err)
	case err != nil:
		return false
	}
	s.note("undone", string(v.Run))
	s.check()
	return true
}

// at are the effects at the bank of one line of a refusal's list: those of the
// key its call sent (the bank is locked).
func (s *story) at(e journal.Effect) map[string]bool {
	v, key, generation := s.view(string(e.Run)), e.Key, 0
	if g, rest, ok := strings.Cut(key, "/"); ok {
		if _, err := fmt.Sscanf(g+" ", "g%d ", &generation); err == nil {
			key = rest
		}
	}
	out := map[string]bool{}
	add := func(sent string) {
		for _, id := range s.bank.made[sent] {
			if !s.bank.writeOff[id] {
				out[id] = true
			}
		}
	}
	for _, g := range newestFirst(v) {
		if g.Attempt != e.Attempt || generation > 0 && g.Generation != generation {
			continue
		}
		if key == journal.FromBody {
			add(g.BodyKey)
		}
		for _, r := range g.Records {
			if r.Key == key {
				add(sentAs(g, r))
			}
		}
	}
	return out
}

// sentAs is the key that a call of a stretch sent to the bank.
func sentAs(g journal.Stretch, r journal.Record) string {
	if r.Request == "" { // a Run
		return fmt.Sprintf("%s/%s~a%d", g.Instance, r.ID, r.Attempt)
	}
	return g.SentKey(r)
}

var leftStanding = regexp.MustCompile(`which stands or may, and nothing says it was given back|may still act, and what it does then no compensation gave back`)

var offer = regexp.MustCompile(`(?:from (\S+) )?with NextKey\(([^)]*)\)`)

// offers are the resets a refusal offers, whose words name the same reset;
// again is the one that sends a refund once more. Every one of them must be
// allowed: a way on is named only where it is true. One that is open unless the
// run above took the end of this one may be refused for that alone. It is judged
// and never followed, which would spend a draw and change the stories of the seeds
// that tests keep.
func (s *story) offers(v journal.View, no *journal.ForwardError) (again *journal.ResetRequest) {
	for _, w := range no.Ways {
		if (w.Reset != nil) != strings.HasPrefix(w.Text, "reset ") {
			s.die("a way on nobody can read: %s", w)
		}
		if w.Reset == nil {
			continue
		}
		unless := w.Unless != "" // it may no longer be open
		req, words := *w.Reset, "reset from "+w.Reset.From
		switch {
		case req.KeepDone && req.DropSignals:
			words += " with KeepDone and DropSignals"
		case req.KeepDone:
			words += " with KeepDone"
		case req.DropSignals:
			words += " with DropSignals"
		}
		if !strings.HasPrefix(w.Text, words+", which ") {
			s.die("a way on whose words name another reset than %+v: %s", req, w)
		}
		var forward *journal.ForwardError
		_, err := journal.PlanReset(v, req, s.read)
		taken := err != nil && strings.Contains(err.Error(), " took the end of child ")
		if errors.As(err, &forward) || taken && !unless {
			s.die("a way on that is refused too: %q: %v", w, err)
		}
		s.count["way on"]++
		if req.KeepDone {
			s.count["way on, KeepDone"]++
			plain := req
			plain.KeepDone = false
			if _, err := journal.PlanReset(v, plain, s.read); errors.As(err, &forward) {
				s.count["way on, KeepDone only"]++
			}
		}
		switch {
		case taken:
			s.count["way on, taken"]++
			continue
		case unless:
			s.count["way on, unless"]++
			continue
		}
		refund := slices.ContainsFunc(v.Records, func(r journal.Record) bool { return r.Key == req.From && r.Compensates != "" })
		if again == nil && refund {
			again = &req
		}
	}
	return again
}

// decide asks the plan first, as an operator does. Something that stands in a
// child which becomes a new one is accepted, by the request the refusal writes
// out; a refund nobody knows about is sent once more, when the refusal says so.
func (s *story) decide(v journal.View, req journal.ResetRequest) journal.ResetRequest {
	for range 40 {
		req.Inline = true
		_, err := journal.PlanReset(v, req, s.read)
		var forward *journal.ForwardError
		if errors.As(err, &forward) {
			if again := s.offers(v, forward); again != nil && s.r.IntN(3) > 0 {
				s.count["from the refund"]++
				return *again
			}
			return req
		}
		if err == nil || !leftStanding.MatchString(err.Error()) {
			return req
		}
		s.count["left standing"]++
		m := offer.FindStringSubmatch(err.Error())
		if m == nil {
			s.die("a refusal that offers no way on: %v", err)
		}
		req.NextKey = nil // the offer is the whole next request
		for _, q := range strings.Split(m[2], ", ") {
			req.NextKey = append(req.NextKey, strings.Trim(q, `"`))
		}
	}
	s.die("an operator who does what each refusal offers never gets a plan: %+v", req)
	return req
}

// itemName is a Spawn item as an operator types it, with a short hash.
func itemName(l journal.ChildLink) string {
	hash, k, _ := strings.Cut(l.Identity[strings.LastIndex(l.Identity, "/")+1:], "#")
	return hash[:8] + "#" + k
}

func fits(l journal.ChildLink, item string) bool {
	hash, k, _ := strings.Cut(item, "#")
	h, n, _ := strings.Cut(l.Identity[strings.LastIndex(l.Identity, "/")+1:], "#")
	return strings.HasPrefix(h, hash) && n == k
}

func (s *story) reset(v journal.View, req journal.ResetRequest) bool {
	s.why = nil
	req = s.decide(v, req)
	ctx := context.Background()
	b, berr := s.store.Begin(ctx, journal.BeginRequest{Run: v.Run, Operator: true, Now: s.clock.Now()})
	if berr != nil {
		if errors.Is(berr, journal.ErrLeaseLost) { // left running by a crash, on a store that cannot tell
			return false
		}
		s.die("an operator's lease: %v", berr)
	}
	before := fmt.Sprint(v.Attempt, v.Status, len(v.Records))
	req.Now, req.Inline = s.clock.Now(), true
	s.mayRenew = nil
	untold := s.untold(v, req)
	_, err := s.store.Reset(ctx, v.Run, b.Lease, req)
	if err != nil {
		if _, serr := s.store.Settle(ctx, b.Lease, journal.Settlement{Run: v.Run, Abandon: true}); serr != nil {
			s.die("giving the run back: %v", serr)
		}
		if !errors.Is(err, journal.ErrMisuse) && !errors.Is(err, journal.ErrNotFound) && !errors.Is(err, journal.ErrRunEnded) {
			s.die("a reset was refused with %v", err)
		}
		if now := s.view(string(v.Run)); fmt.Sprint(now.Attempt, now.Status, len(now.Records)) != before {
			s.die("a refused reset changed the run")
		}
		if errors.As(err, &s.why) {
			s.count["refused forward"]++
			if s.why.Run != journal.RunID(s.name) { // a child asked alone
				s.why = nil
			}
		}
		s.note("refused reset", fmt.Sprintf("%+v: %v", req, err))
		return false
	}
	s.note("reset", fmt.Sprintf("%+v", req))
	if untold != "" {
		s.die("%s", untold)
	}
	s.bank.renewAgain(s.mayRenew)
	if req.DropSignals {
		s.dropped = true
	}
	if s.resets++; s.resets == 2 {
		s.count["resets in a row"]++
	}
	for _, k := range req.NextKey {
		s.count["next key"]++
		key, item, inside := strings.Cut(k, "/")
		if inside {
			s.count["inside a child"]++
		}
		for _, r := range callsNamed(v, key) {
			if r.Kind == journal.KindDo {
				s.bank.allow(r.Request)
			}
			for _, l := range s.childrenOf(v, r) {
				if item == "" || fits(l, item) {
					s.allowIn(s.view(string(l.Run)))
				}
			}
		}
	}
	return true
}

// callsNamed is the call an operator names: of the run's current attempt, or,
// when that one has not made it, of the newest attempt of its generation that did.
func callsNamed(v journal.View, key string) []journal.Record {
	named := func(r journal.Record) bool { return r.Key == key }
	if i := slices.IndexFunc(v.Records, named); i >= 0 {
		return v.Records[i : i+1]
	}
	for _, p := range slices.Backward(v.Past) {
		if i := slices.IndexFunc(p.Records, named); i >= 0 && p.Instance == v.Instance {
			return p.Records[i : i+1]
		}
	}
	return nil
}

// allowIn notes that every request in a child, and in its own children, gets a
// new key.
func (s *story) allowIn(v journal.View) {
	seen := map[string]bool{}
	for _, i := range append([]string{v.Instance, v.FirstInstance}, instances(v)...) {
		if !seen[i] {
			seen[i] = true
			s.bank.allow(i + "/")
		}
	}
	links := slices.Clone(v.Children)
	for _, p := range v.Past {
		links = append(links, p.Children...)
	}
	for _, l := range links {
		if c := s.view(string(l.Run)); !seen[string(l.Run)] {
			seen[string(l.Run)] = true
			s.allowIn(c)
		}
	}
}

func instances(v journal.View) []string {
	var out []string
	for _, p := range v.Past {
		out = append(out, p.Instance)
	}
	return out
}

// childrenOf are the children of a call. A process that died right after it
// saved the call never linked it to each child it is about to take up again:
// those are found under the attempt that started it.
func (s *story) childrenOf(v journal.View, r journal.Record) []journal.ChildLink {
	var out []journal.ChildLink
	seen := map[journal.RunID]bool{}
	add := func(l journal.ChildLink) {
		if !seen[l.Run] {
			seen[l.Run] = true
			out = append(out, l)
		}
	}
	for _, l := range v.Children {
		if l.Record == r.Key {
			add(l)
		}
	}
	for _, p := range slices.Backward(v.Past) {
		for _, l := range p.Children {
			id, _, _ := strings.Cut(l.Record, "#")
			if r.Request != "" && l.Identity == r.Request || r.Kind == journal.KindSpawn && id == r.ID && p.Instance == v.Instance {
				add(l)
			}
		}
	}
	return out
}

func (s *story) childReset() {
	v := s.view(s.name)
	if len(v.Children) == 0 {
		return
	}
	all := s.family(v)
	c := s.view(all[s.r.IntN(len(all))])
	if len(c.Records) == 0 {
		return
	}
	if s.reset(c, journal.ResetRequest{From: journal.FromStart}) {
		s.count["child reset"]++
	}
}
