package journal

import (
	"encoding/json"
	"errors"
	"fmt"
	"math/rand"
	"slices"
	"strings"
	"testing"
	"time"
)

// till is a random life of an order that pays through a child, with a
// provider that knows a charge by its key alone. The child charges in a saved
// call or in its body, in one generation or two; the order may give the charge
// back; starts are refused, passes crash, and an
// operator resets, with a new key only where the library asks for one. Never
// may two charges for one order stand, or an order be paid by a charge that
// was given back, unless a reset said so (NextKey).
type till struct {
	t        *testing.T
	r        *rand.Rand
	st       *Store
	runs     map[RunID]*RunState
	job      bool // the child is a plain job: it charges in its body
	months   int  // generations of the child, one charge each
	died     bool // a worker did, once
	over     bool // the order goes no further: something of it was given back
	charged  map[string]bool
	returned map[string]bool
	accepted map[string]bool    // a reset with NextKey took them as they are
	made     map[RunID][]string // the keys a child's attempt sent
	attempt  map[RunID]int
	log      []string
	now      time.Time
}

func (w *till) l(s string, a ...any) { w.log = append(w.log, fmt.Sprintf(s, a...)) }

func (w *till) die(s string, a ...any) {
	w.t.Helper()
	w.t.Fatalf("%s\n%s", fmt.Sprintf(s, a...), strings.Join(w.log, "\n"))
}

func (w *till) no(err error) {
	w.t.Helper()
	if err != nil {
		w.die("%v", err)
	}
}

// check: at most one charge of each month stands that nobody accepted.
func (w *till) check() {
	w.t.Helper()
	months := map[string][]string{}
	for k := range w.charged {
		if !w.returned[k] && !w.accepted[k] {
			m := k[strings.LastIndex(k, "@")+1:]
			months[m] = append(months[m], k)
		}
	}
	for m, ks := range months {
		if len(ks) > 1 {
			w.die("%s was charged %d times and no reset said so: %v", m, len(ks), ks)
		}
	}
}

// charge asks the provider: done, a no, or an answer nobody got.
func (w *till) charge(key string, month int) (Status, bool) {
	k := fmt.Sprintf("%s@month %d", key, month)
	st, definite := StatusDone, true
	switch x := w.r.Intn(6); {
	case w.charged[k]: // it gives back what it answered
	case x == 0:
		return StatusFailed, true
	case x == 1: // the reply was lost, before or after it charged
		if w.r.Intn(2) == 0 {
			w.charged[k] = true
		}
		return StatusFailed, false
	}
	if w.charged[k] && w.returned[k] && !w.accepted[k] {
		w.die("the charge %s was given back and is taken as paid", k)
	}
	w.charged[k] = true
	return st, definite
}

func (w *till) begin(id RunID) (*RunState, Lease) {
	s := w.runs[id]
	if s == nil || s.Status != RunQueued && s.Status != RunRunning || s.Operator {
		return nil, Lease{}
	}
	b, err := w.st.Begin(bg, BeginRequest{Run: id, Flow: s.Flow, Version: 1, InputFP: s.StartFP, Input: s.StartInput, Now: w.now})
	w.no(err)
	if b.Lease == (Lease{}) {
		return nil, Lease{}
	}
	return s, b.Lease
}

func (w *till) settle(id RunID, l Lease, set Settlement) {
	set.Run, set.Now = id, w.now
	_, err := w.st.Settle(bg, l, set)
	w.no(err)
	w.l("%s settles %s -> %s", id, set.Status, w.runs[id].Status)
}

// sent forgets what an older attempt of a child sent. The generations that ended before
// the one the child was reset in are not started again, so they belong to the new attempt.
func (w *till) sent(id RunID) {
	s := w.runs[id]
	if s == nil || s.Attempt == w.attempt[id] {
		return
	}
	w.attempt[id] = s.Attempt
	w.made[id] = slices.DeleteFunc(w.made[id], func(k string) bool {
		return !slices.ContainsFunc(earlierMonths(s.Generation), func(m string) bool { return strings.HasSuffix(k, m) })
	})
}

// earlierMonths are the ends of the keys sent in the generations before this one.
func earlierMonths(generation int) (out []string) {
	for month := 1; month < generation; month++ {
		out = append(out, fmt.Sprintf("@month %d", month))
	}
	return out
}

func (w *till) child(id RunID) {
	s, l := w.begin(id)
	if s == nil {
		return
	}
	month := s.Generation
	if w.r.Intn(6) == 0 { // a check before the charge fails
		w.settle(id, l, Settlement{Status: RunFailed, Err: &SavedError{Msg: "check down"}})
		return
	}
	var st Status
	var definite bool
	key := BodyKey(s.Instance)
	if !w.job {
		key = s.Instance + "/charge"
	}
	key = WithDecline(key, s.Declines[key])
	w.sent(id)
	w.made[id] = append(w.made[id], fmt.Sprintf("%s@month %d", key, month))
	st, definite = w.charge(key, month)
	w.l("%s charges month %d under %s: %s, definite %v", id, month, key, st, definite)
	if !w.job {
		w.no(w.st.Put(bg, id, l, Record{Key: "charge#0", ID: "charge", Kind: KindDo, Request: s.Instance + "/charge", Keyed: true, Status: st, Definite: definite, Attempt: s.Attempt}))
	}
	if w.r.Intn(8) == 0 {
		w.l("%s dies", id)
		w.died = true
		return // stays running: its worker is dead
	}
	switch {
	case st != StatusDone:
		w.settle(id, l, Settlement{Status: RunFailed, Anchor: "charge#0", BodyDefinite: definite, BodyKeyed: true, Err: &SavedError{Msg: "charge failed"}})
	case month < w.months:
		w.settle(id, l, Settlement{Status: RunQueued, BodyKeyed: true, Continue: &Continue{Input: []byte("1"), Codec: JSONCodec, Instance: fmt.Sprintf("%s.%d", s.FirstInstance, month+1)}})
	default:
		w.settle(id, l, Settlement{Status: RunDone, Output: []byte("1"), Codec: JSONCodec, BodyKeyed: true})
	}
}

func (w *till) order(calm bool) {
	s, l := w.begin("p")
	if s == nil {
		return
	}
	put := func(r Record) { r.Attempt = s.Attempt; w.no(w.st.Put(bg, "p", l, r)) }
	c := s.Calls["c#0"]
	if c == nil {
		put(Record{Key: "c#0", ID: "c", Kind: KindCall, Request: "kid", Child: WithDecline("kid", s.Declines["kid"]), Status: StatusRunning})
		c = s.Calls["c#0"]
	}
	at := Address{Instance: s.Instance, Attempt: c.Record.Attempt, Key: "c#0"}
	if c.Record.Status == StatusRunning {
		key := c.Record.Child
		id := RunID("k." + key)
		req := BeginRequest{Run: id, Flow: "pay", Key: key, Version: 1, Input: []byte("1"), InputFP: "1", Now: w.now, ParentLease: l,
			Parent: &Parent{Run: "p", Address: at.String(), Identity: "kid"}}
		if k := w.runs[id]; k != nil && k.Status == RunRunning {
			req.LeaseOver = true
		}
		if !calm && w.r.Intn(3) == 0 {
			req.Refused = &SavedError{Msg: "refused"}
		}
		b, _, err := w.st.Create(bg, req)
		if errors.Is(err, ErrUnsettled) {
			w.l("order a%d asks for %s: %v", s.Attempt, key, err)
			w.settle("p", l, Settlement{Status: RunChanged, Err: &SavedError{Msg: err.Error()}})
			return
		}
		w.no(err)
		w.l("order a%d asks for %s, refused %v: %s, unstarted %v", s.Attempt, key, req.Refused != nil, b.Status, b.Unstarted)
		if w.r.Intn(6) == 0 {
			return // the pass dies here
		}
		r := s.Calls["c#0"].Record
		r.Status = StatusWaiting
		put(r)
	}
	var end *ChildEnd
	for _, x := range s.Signals {
		if x.Record.ID == at.EndSignal() {
			end = &ChildEnd{}
			w.no(json.Unmarshal(x.Record.Output, end))
			r := s.Calls["c#0"].Record
			r.Took, r.Status, r.Definite = x.Record.Key, StatusDone, true
			if end.Status != RunDone {
				r.Status, r.Definite = StatusFailed, end.Definite
			}
			put(r)
		}
	}
	if end == nil {
		w.settle("p", l, Settlement{Status: RunWaiting, Waits: []Waiting{{Kind: KindCall, Key: "c#0"}}})
		return
	}
	if w.r.Intn(2) == 0 { // a later step fails, and the order gives back what the child's last attempt charged, or may have: never what an earlier one left
		w.sent(end.Ref.ID)
		for _, k := range w.made[end.Ref.ID] {
			w.returned[k] = w.charged[k]
		}
		put(Record{Key: "void#0", ID: "void", Kind: KindDo, Request: "void", Keyed: true, Compensates: "c#0", Status: StatusDone, Definite: true, Started: w.now})
		w.l("order compensates %s child", end.Status)
	}
	w.settle("p", l, Settlement{Status: RunFailed, Anchor: "c#0", Err: &SavedError{Msg: "no courier"}})
}

// left holds the refusal's list to the provider: a charge nobody gave back is on
// it, and what it says stands was charged.
func (w *till) left(f *ForwardError) {
	stands, listed := false, map[EffectState]bool{}
	for k := range w.charged {
		stands = stands || !w.returned[k]
	}
	for _, e := range f.Effects {
		listed[e.State] = true
	}
	if stands && !listed[EffectStands] && !listed[EffectMayStand] && !listed[EffectMayBeGivenBack] && !listed[EffectRuns] || !stands && listed[EffectStands] && !(w.job && w.died) { // nobody knows whether a job that died read its key
		w.die("a charge stands: %v, and the refusal says %v", stands, f)
	}
}

func (w *till) reset(id RunID, from string) {
	s := w.runs[id]
	if s == nil || s.Status == RunRunning || s.Status == RunCancelled || from == "c#0" && s.Calls[from] == nil {
		return
	}
	try := func(req ResetRequest) error {
		b, err := w.st.Begin(bg, BeginRequest{Run: id, Operator: true, Now: w.now})
		w.no(err)
		req.From, req.Now = from, w.now
		if _, err = w.st.Reset(bg, id, b.Lease, req); err != nil {
			_, _ = w.st.Settle(bg, b.Lease, Settlement{Run: id, Abandon: true, Now: w.now})
		}
		w.l("reset %s from %s next %v: %v", id, from, req.NextKey, err)
		return err
	}
	err := try(ResetRequest{KeepDone: w.r.Intn(4) == 0})
	var forward *ForwardError
	if errors.As(err, &forward) { // the order goes no further: a person reads the list, and makes another
		w.over = true
		w.left(forward)
		return
	}
	if err != nil && !errors.Is(err, ErrMisuse) {
		w.die("reset: %v", err)
	}
	if err != nil && id == "p" && w.r.Intn(3) == 0 { // a person looked at the provider, and says so
		for k := range w.charged {
			w.accepted[k] = true
		}
		w.no(try(ResetRequest{NextKey: []string{"c#0"}}))
	}
}

func TestOneChargePerOrder(t *testing.T) {
	forwards := 0
	for seed := int64(0); seed < lives(6000); seed++ {
		r := rand.New(rand.NewSource(seed))
		m := &memTable{runs: map[RunID]*RunState{}}
		w := &till{t: t, r: r, st: NewStore(m, StoreOptions{}), runs: m.runs, job: r.Intn(2) == 0, months: 1 + r.Intn(2), charged: map[string]bool{}, returned: map[string]bool{},
			accepted: map[string]bool{}, made: map[RunID][]string{}, attempt: map[RunID]int{}, now: time.Unix(1000, 0)}
		w.l("seed %d, job %v, %d months", seed, w.job, w.months)
		w.no(newParent(w.st))
		kids := func() (out []RunID) {
			for n := range 8 {
				if id := RunID("k." + WithDecline("kid", n)); w.runs[id] != nil {
					out = append(out, id)
				}
			}
			return out
		}
		for range 50 {
			w.now = w.now.Add(time.Second)
			ks := kids()
			switch x := r.Intn(20); {
			case x < 7:
				w.order(false)
			case x < 14 && len(ks) > 0:
				w.child(ks[r.Intn(len(ks))])
			case x < 17:
				w.reset("p", "c#0")
			case x == 17 && len(ks) > 0:
				// the child the order asks for: one it moved on from is no part of it
				w.reset(RunID("k."+WithDecline("kid", w.runs["p"].Declines["kid"])), FromStart)
			case x == 18 && len(ks) > 0:
				if k := w.runs[ks[r.Intn(len(ks))]]; k.Status != RunRunning && !k.Status.Ended() {
					_, err := w.st.Cancel(bg, k.Run, w.now, false)
					w.no(err)
				}
			}
			w.check()
			if w.over {
				forwards++
				break
			}
		}
	}
	if forwards == 0 {
		t.Error("no order was ever refused over a compensation")
	}
	t.Logf("%d orders went no further over a compensation", forwards)
}
