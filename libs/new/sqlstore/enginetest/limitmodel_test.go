package enginetest_test

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"math/rand/v2"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/clock"
	"github.com/ubgo/workflow/engine/backend"
	"github.com/ubgo/workflow/journal"
	"github.com/ubgo/workflow/memory"
	"github.com/ubgo/workflow/sqlstore"
	"github.com/ubgo/workflow/sqlstore/enginetest"
)

// TestAModelSaysWhoMayStart plays random starts, ends, waits, failures and dead workers on
// three limit keys while an operator sets maxima (SetLimit), the plan of a customer changes
// (engine.MaxOf), releases bring another number in LimitBy, and a script outside takes slots
// (engine.HeldOutside). A model of a few lines alone says which start is skipped and which run
// is admitted, and when all is quiet no run may wait whose keys have room. Two stores that
// agree with each other can both be wrong; this compares each with the words of LimitBy,
// SkipWhenFull, SetLimit and MaxOf.
func TestAModelSaysWhoMayStart(t *testing.T) {
	play := func(t *testing.T, be limitStore, clk *clock.Fake, lives int) {
		told := map[string]int{}
		for seed := range lives {
			l := newLimitLife(t, be, clk, uint64(seed), told)
			if l.play(200); t.Failed() {
				from := max(len(l.log)-60, 0)
				t.Fatalf("life %d; its last steps:\n%s", seed, strings.Join(l.log[from:], "\n"))
			}
		}
		for _, k := range slices.Sorted(maps.Keys(told)) {
			t.Logf("%7d %s", told[k], k)
		}
		for _, k := range limitStories {
			if told[k] == 0 {
				t.Errorf("in none of %d lives: %s", lives, k)
			}
		}
	}
	start := time.Date(2027, 1, 4, 9, 0, 0, 0, time.UTC)
	t.Run("memory", func(t *testing.T) {
		t.Parallel()
		clk := clock.NewFake(start)
		play(t, memory.New(memory.WithClock(clk)), clk, 400)
	})
	enginetest.Each(t, func(t *testing.T, e enginetest.Engine) {
		t.Parallel()
		clk := clock.NewFake(start)
		play(t, e.Open(t, e.Loc(t), sqlstore.WithClock(clk)).Backend(), clk, 40)
	})
}

const (
	skippedFull    = "a start was skipped"
	skippedByHand  = "a start was skipped by a maximum of SetLimit"
	startedOnZero  = "a start made its run though the last answer of MaxOf was 0"
	startedRaised  = "a start made its run since a release had raised the number"
	skippedLowered = "a start was skipped since a release had lowered the number"
	wasRefused     = "a run was refused at a full key"
	wasAdmitted    = "a run was admitted"
	outsideFilled  = "a run was refused for a slot taken outside"
	workerDied     = "a worker died with a run"
	diedUnadmitted = "a worker died between a claim and its admission"
	wasResumed     = "a failed run was resumed"
	otherKeys      = "a run went on with other keys"
	wasCancelled   = "a run that no worker had was cancelled"
	waitsForDead   = "a run waits for a slot that was offered to a worker who died"
)

var limitStories = []string{skippedFull, skippedByHand, startedOnZero, startedRaised, skippedLowered, wasRefused,
	wasAdmitted, outsideFilled, workerDied, diedUnadmitted, wasResumed, otherKeys, wasCancelled, waitsForDead}

// limitStore is a backend with limits.
type limitStore interface {
	backend.Backend
	backend.Limiter
}

const (
	limitLease   = 10 * time.Second
	limitRecheck = time.Second // the give-back delay of an engine
)

// maxFrom is who gave the maximum that the store knows.
type maxFrom int

const (
	fromCode maxFrom = iota
	fromHand
	fromPlan
)

type knownMax struct {
	from  maxFrom
	limit backend.Limit
}

// limitRun is a run as the model knows it.
type limitRun struct {
	id      workflow.RunID
	status  journal.RunStatus
	due     time.Time          // of a run that waits
	named   []journal.LimitKey // the keys the store has of it
	next    []journal.LimitKey // the keys of its generation, which its next admission names
	held    map[string]bool
	lease   *journal.Lease // nil: in no pass, or its worker is dead
	waitsAt string         // the key that its last admission found full
	// offered is the key it waited at when a worker claimed it and died before the admission: the
	// slot that it was claimed for stays with the run until the lease is over.
	offered string
}

func (r *limitRun) names(key string) bool {
	return slices.ContainsFunc(r.named, func(k journal.LimitKey) bool { return k.Key == key })
}

// limitLife is one life of three keys.
type limitLife struct {
	t    *testing.T
	ctx  context.Context
	rnd  *rand.Rand
	be   limitStore
	clk  *clock.Fake
	told map[string]int
	log  []string

	flow                  string
	byCode, byPlan, byOut string // the keys: one without MaxOf and HeldOutside, and one with each
	code                  map[string]int
	plan                  backend.Limit // what MaxOf says of byPlan today
	outside               int           // what HeldOutside counts of byOut today
	known                 map[string]knownMax
	runs                  []*limitRun
}

func newLimitLife(t *testing.T, be limitStore, clk *clock.Fake, seed uint64, told map[string]int) *limitLife {
	l := &limitLife{t: t, ctx: context.Background(), rnd: rand.New(rand.NewPCG(seed, 24)), be: be, clk: clk, told: told,
		flow: fmt.Sprintf("f%d", seed), known: map[string]knownMax{}, plan: backend.MaxRuns(2)}
	l.byCode, l.byPlan, l.byOut = l.flow+":code", l.flow+":plan", l.flow+":outside"
	l.code = map[string]int{l.byCode: 1, l.byPlan: 2, l.byOut: 2}
	return l
}

func (l *limitLife) keys() []string { return []string{l.byCode, l.byPlan, l.byOut} }

func (l *limitLife) note(f string, args ...any) { l.log = append(l.log, fmt.Sprintf(f, args...)) }

func (l *limitLife) tell(story string) { l.told[story]++ }

func (l *limitLife) play(steps int) {
	for i := range steps {
		oneOf(l.rnd, i, []op{
			{24, "start", func(int) { l.start() }},
			{24, "work", func(int) { l.work(1+l.rnd.IntN(3), false) }},
			{26, "settle", l.settle},
			{4, "advance", func(int) { l.advance(time.Duration(l.rnd.IntN(1500)) * time.Millisecond) }},
			{3, "die", func(int) { l.die() }},
			{4, "resume", func(int) { l.resume() }},
			{4, "release", func(int) { l.release() }},
			{4, "plan", func(int) { l.newPlan() }},
			{3, "cancel", func(int) { l.cancel(l.some(atRest)) }},
			{2, "close", func(int) { l.closeAccount() }},
			{3, "outside", func(int) { l.outside = l.rnd.IntN(3); l.note("outside %d", l.outside) }},
			{3, "set limit", func(int) { l.setLimit(l.keys()[l.rnd.IntN(3)], l.someLimit()) }},
			{4, "quiet", func(int) { l.quiet() }},
		})
		if i%10 == 9 {
			l.compare()
		}
		if l.t.Failed() {
			return
		}
	}
	l.finish()
}

func (l *limitLife) someLimit() backend.Limit {
	if n := l.rnd.IntN(5); n < 4 {
		return backend.MaxRuns(n)
	}
	return backend.NoLimit
}

// draw is the keys of a run, as a program with the numbers of today or an older one gives them.
func (l *limitLife) draw() (keys []journal.LimitKey) {
	all := l.keys()
	for _, i := range l.rnd.Perm(3)[:1+l.rnd.IntN(2)] {
		keys = append(keys, journal.LimitKey{Key: all[i], SkipWhenFull: l.rnd.IntN(2) == 0, ReleaseWhileWaiting: l.rnd.IntN(3) == 0})
	}
	return l.numbered(keys)
}

func (l *limitLife) numbered(keys []journal.LimitKey) []journal.LimitKey {
	keys = slices.Clone(keys)
	for i := range keys {
		if keys[i].Max = l.code[keys[i].Key]; l.rnd.IntN(8) == 0 { // a program of another release still runs
			keys[i].Max = 1 + l.rnd.IntN(4)
		}
	}
	return keys
}

// using counts the runs that name a key and are queued, running or waiting with its slot.
func (l *limitLife) using(key string) (n int) {
	for _, r := range l.runs {
		if r.names(key) && !r.status.Stopped() && (r.held[key] || r.status != journal.RunWaiting) {
			n++
		}
	}
	return n
}

// holding counts the runs that hold a slot of a key.
func (l *limitLife) holding(key string) (n int) {
	for _, r := range l.runs {
		if r.held[key] {
			n++
		}
	}
	return n
}

func full(n int, l backend.Limit) bool {
	c, capped := l.N()
	return capped && n >= c
}

// skips says whether a start with SkipWhenFull is skipped at a key. The maximum is that of
// SetLimit when there is one, else the one of the program that starts, and an answer of MaxOf
// counts as it was last given, but for a key that no run uses: there nobody would ask again.
func (l *limitLife) skips(k journal.LimitKey) bool {
	n, own := l.using(k.Key), backend.MaxRuns(k.Max)
	known, ok := l.known[k.Key]
	switch {
	case !ok || known.from == fromCode:
		if ok && full(n, known.limit) != full(n, own) {
			l.tell(map[bool]string{true: skippedLowered, false: startedRaised}[full(n, own)])
		}
		return full(n, own)
	case known.from == fromPlan && n == 0:
		if full(0, known.limit) {
			l.tell(startedOnZero)
		}
		return false
	}
	if known.from == fromHand && full(n, known.limit) {
		l.tell(skippedByHand)
	}
	return full(n, known.limit)
}

func (l *limitLife) start() {
	r := &limitRun{id: workflow.RunID(fmt.Sprintf("%s-%04d", l.flow, len(l.log))), status: journal.RunQueued, named: l.draw(), held: map[string]bool{}}
	r.next = r.named
	at := "" // the key it is skipped at
	for _, k := range r.named {
		if at == "" && k.SkipWhenFull && l.skips(k) {
			at = k.Key
		}
	}
	l.note("start %s %+v; the model: skipped at %q", r.id, r.named, at)
	_, err := l.be.Create(l.ctx, backend.NewRun{ID: r.id, Instance: "i" + string(r.id), Flow: l.flow, Input: []byte(`1`), InputFP: "1",
		Codec: "json", Version: 1, Limits: r.named})
	switch {
	case err != nil && !errors.Is(err, workflow.ErrSkipped):
		l.t.Errorf("start %s: %v", r.id, err)
	case (err != nil) != (at != ""):
		l.t.Errorf("start %s with %+v: %v; by the model it is skipped at %q", r.id, r.named, err, at)
	}
	if at != "" {
		l.tell(skippedFull)
		return
	}
	l.runs = append(l.runs, r)
	for _, k := range r.named {
		if k.SkipWhenFull {
			l.codeSays(k)
		}
	}
	l.clk.Advance(time.Millisecond)
}

// codeSays saves the number of a program, which counts while nobody else gave one.
func (l *limitLife) codeSays(k journal.LimitKey) {
	if known, ok := l.known[k.Key]; !ok || known.from == fromCode {
		l.known[k.Key] = knownMax{fromCode, backend.MaxRuns(k.Max)}
	}
}

// work claims up to n runs and asks for the slots of each. With sure nothing goes wrong on the
// way: MaxOf answers, and no worker dies.
func (l *limitLife) work(n int, sure bool) (took int) {
	cs, _, err := l.be.Claim(l.ctx, backend.ClaimRequest{Node: "n" + l.flow, Max: n, Lease: limitLease, LiveWithin: time.Hour,
		Flows: map[string]backend.ServedFlow{l.flow: {Versions: []backend.ServedVersion{{Version: 1}}}}})
	if err != nil {
		l.t.Errorf("claim: %v", err)
		return 0
	}
	died := false
	for _, c := range cs {
		i := slices.IndexFunc(l.runs, func(r *limitRun) bool { return r.id == c.Row.ID })
		if i < 0 || l.runs[i].lease != nil || l.runs[i].status.Stopped() {
			l.t.Errorf("claim took %s, which is in a pass or ended", c.Row.ID)
			return 0
		}
		r := l.runs[i]
		r.status, r.offered = journal.RunRunning, ""
		waitedAt := r.waitsAt
		r.waitsAt = ""
		if !sure && l.rnd.IntN(12) == 0 {
			l.note("the worker of %s dies before the admission", r.id)
			l.tell(diedUnadmitted)
			r.offered, died = waitedAt, true
			continue
		}
		r.lease = &c.Lease
		l.admit(r, sure)
	}
	if died && l.rnd.IntN(2) == 0 { // the others look for work while its lease still runs
		l.quiet()
	}
	return len(cs)
}

func (l *limitLife) admit(r *limitRun, sure bool) {
	r.next = l.numbered(r.next)
	r.named = r.next
	a := backend.Admission{Run: r.id, Lease: *r.lease, Keys: r.named, Max: map[string]backend.Limit{}, Outside: map[string]int{}}
	for k := range r.held {
		if !r.names(k) {
			delete(r.held, k)
		}
	}
	for _, k := range r.named {
		switch {
		case k.Key == l.byOut && l.outside > 0:
			a.Outside[k.Key], a.RecheckAt = l.outside, l.clk.Now().Add(limitRecheck)
			l.codeSays(k)
		case k.Key == l.byPlan:
			a.RecheckAt = l.clk.Now().Add(limitRecheck)
			if sure || l.rnd.IntN(8) > 0 {
				a.Max[k.Key] = l.plan
				l.known[k.Key] = knownMax{fromPlan, l.plan}
				continue
			}
			l.codeSays(k) // MaxOf failed: the last known one stays
		default:
			l.codeSays(k)
		}
	}
	at := ""
	for _, k := range r.named {
		n := l.holding(k.Key)
		if at == "" && !r.held[k.Key] && full(n+a.Outside[k.Key], l.known[k.Key].limit) {
			if at = k.Key; !full(n, l.known[k.Key].limit) {
				l.tell(outsideFilled)
			}
		}
	}
	l.note("admit %s %+v max %+v outside %v; the model: full is %q", r.id, a.Keys, a.Max, a.Outside, at)
	ok, _, err := l.be.Admit(l.ctx, a)
	if err != nil || ok != (at == "") {
		l.t.Errorf("admit %s with %+v: %v, %v; by the model the full key is %q", r.id, a.Keys, ok, err, at)
		return
	}
	if ok {
		l.tell(wasAdmitted)
		for _, k := range r.named {
			r.held[k.Key] = true
		}
		return
	}
	l.tell(wasRefused)
	r.status, r.lease, r.waitsAt = journal.RunQueued, nil, at
	l.kept(r)
}

// kept reads which slots a refused run kept: all it had, or none when it would close a circle of
// runs that wait for each other. Which of the two is not the model's question.
func (l *limitLife) kept(r *limitRun) {
	had := len(r.held)
	for k := range r.held {
		rows, _, err := l.be.Holders(l.ctx, k, 1000)
		if err != nil {
			l.t.Errorf("holders of %s: %v", k, err)
		}
		if !slices.ContainsFunc(rows, func(x backend.RunRow) bool { return x.ID == r.id }) {
			delete(r.held, k)
		}
	}
	if len(r.held) != had && len(r.held) != 0 {
		l.t.Errorf("run %s was refused with %d slots and kept %d: want all or none", r.id, had, len(r.held))
	}
}

// some is one of the runs that f says yes to, nil for none.
func (l *limitLife) some(f func(r *limitRun) bool) *limitRun {
	var fit []*limitRun
	for _, r := range l.runs {
		if f(r) {
			fit = append(fit, r)
		}
	}
	if len(fit) == 0 {
		return nil
	}
	return fit[l.rnd.IntN(len(fit))]
}

func inPass(r *limitRun) bool { return r.lease != nil }

// settle ends a pass: the run is done, failed, waits, or goes on as a new generation that may
// name other keys.
func (l *limitLife) settle(i int) {
	r := l.some(inPass)
	if r == nil {
		return
	}
	s := journal.Settlement{Run: r.id, Status: journal.RunDone, Output: []byte(`1`), Codec: "json"}
	switch l.rnd.IntN(8) {
	case 0, 1, 2:
		r.due = l.clk.Now().Add(time.Duration(l.rnd.IntN(3)) * time.Second)
		s = journal.Settlement{Run: r.id, Status: journal.RunWaiting, DueAt: r.due}
	case 3: // after a call, or it could not be resumed
		id := fmt.Sprintf("look%d", i)
		look := journal.Record{Key: id + "#0", ID: id, Kind: journal.KindRun, Status: journal.StatusDone, Output: []byte(`1`), Codec: "json", Attempt: 1}
		if err := l.be.Put(l.ctx, r.id, *r.lease, look); err != nil {
			l.t.Errorf("put %s: %v", r.id, err)
		}
		s = journal.Settlement{Run: r.id, Status: journal.RunFailed, Err: &journal.SavedError{Msg: "no"}}
	case 4:
		next := &journal.Continue{Input: []byte(`2`), Codec: "json", Instance: fmt.Sprintf("c%d%s", i, r.id)}
		s = journal.Settlement{Run: r.id, Status: journal.RunQueued, Continue: next}
		if r.next = l.draw(); !slices.EqualFunc(r.next, r.named, func(a, b journal.LimitKey) bool { return a.Key == b.Key }) {
			l.tell(otherKeys)
		}
	}
	l.end(r, s)
}

func (l *limitLife) end(r *limitRun, s journal.Settlement) {
	l.note("settle %s %s", r.id, s.Status)
	if _, err := l.be.Settle(l.ctx, *r.lease, s); err != nil {
		l.t.Errorf("settle %s %s: %v", r.id, s.Status, err)
	}
	r.status, r.lease = s.Status, nil
	for _, k := range r.named {
		if s.Status.Stopped() || s.Status == journal.RunWaiting && k.ReleaseWhileWaiting {
			delete(r.held, k.Key)
		}
	}
}

// die leaves a run to a worker that is heard of no more: it keeps its slots, and another
// worker takes it when its lease is over.
func (l *limitLife) die() {
	if r := l.some(inPass); r != nil {
		l.note("the worker of %s dies", r.id)
		r.lease = nil
		l.tell(workerDied)
	}
}

// advance moves the clock. The workers that live renew their leases.
func (l *limitLife) advance(d time.Duration) {
	l.note("advance %v", d)
	l.clk.Advance(d)
	for _, r := range l.runs {
		if r.lease == nil {
			continue
		}
		if _, err := l.be.Renew(l.ctx, r.id, *r.lease, limitLease); err != nil {
			l.t.Errorf("renew %s: %v", r.id, err)
		}
	}
}

func (l *limitLife) resume() {
	r := l.some(func(r *limitRun) bool { return r.status == journal.RunFailed })
	if r == nil {
		return
	}
	l.note("resume %s", r.id)
	if _, err := l.be.Resume(l.ctx, r.id); err != nil {
		l.t.Errorf("resume %s: %v", r.id, err)
	}
	r.status = journal.RunQueued
	l.tell(wasResumed)
}

// atRest reports whether a cancel ends the run at once.
func atRest(r *limitRun) bool { return r.status == journal.RunQueued || r.status == journal.RunWaiting }

func (l *limitLife) cancel(r *limitRun) {
	if r == nil {
		return
	}
	l.note("cancel %s", r.id)
	if _, err := l.be.Cancel(l.ctx, r.id); err != nil {
		l.t.Errorf("cancel %s: %v", r.id, err)
	}
	r.status = journal.RunCancelled
	clear(r.held)
	l.tell(wasCancelled)
}

// closeAccount is a customer who leaves: the plan says 0, and when the workers have seen that, all that waits is
// cancelled.
func (l *limitLife) closeAccount() {
	l.plan = backend.MaxRuns(0)
	l.note("the customer leaves, the plan says 0")
	l.quiet()
	for _, r := range l.runs {
		if atRest(r) && r.names(l.byPlan) {
			l.cancel(r)
		}
	}
}

// release is a release of the app with another number for one of the keys.
func (l *limitLife) release() {
	k := l.keys()[l.rnd.IntN(3)]
	l.code[k] = 1 + l.rnd.IntN(4)
	l.note("the code says %d for %s", l.code[k], k)
}

func (l *limitLife) newPlan() {
	l.plan = l.someLimit()
	l.note("the plan says %+v", l.plan)
}

func (l *limitLife) setLimit(key string, m backend.Limit) {
	l.note("set limit %s %+v", key, m)
	if err := l.be.SetLimit(l.ctx, key, m); err != nil {
		l.t.Errorf("set limit %s: %v", key, err)
	}
	l.known[key] = knownMax{fromHand, m}
}

// quiet lets the workers take what there is until a claim finds nothing. Then each run that is
// due and in no pass lacks the slot of a key that is full. That is today's answer of MaxOf and
// of HeldOutside, since both are asked again after the give-back delay.
func (l *limitLife) quiet() {
	l.note("quiet")
	l.advance(limitRecheck + time.Millisecond)
	for range 20 + 4*len(l.runs) {
		if l.work(3, true) == 0 {
			l.nobodyForgotten()
			return
		}
		if l.t.Failed() {
			return
		}
	}
	l.t.Errorf("%d claims, and there is still a run to take: a run goes round and round", 20+4*len(l.runs))
}

func (l *limitLife) nobodyForgotten() {
	now := l.clk.Now()
	for _, r := range l.runs {
		due := r.status == journal.RunQueued || r.status == journal.RunWaiting && !r.due.After(now)
		lacks := func(offers bool) bool {
			return slices.ContainsFunc(r.named, func(k journal.LimitKey) bool { return !r.held[k.Key] && l.fullToday(k.Key, offers) })
		}
		if !due || lacks(false) {
			continue
		}
		if lacks(true) {
			l.tell(waitsForDead)
			continue
		}
		l.t.Errorf("run %s is %s and no worker gets it, and no key it names is full: %s", r.id, r.status, l.state(r.named))
	}
}

// fullToday says whether a key has no slot for one more run. With offers a slot that was offered
// to a worker who died counts as taken.
func (l *limitLife) fullToday(key string, offers bool) bool {
	n := l.holding(key)
	for _, r := range l.runs {
		if offers && r.offered == key {
			n++
		}
	}
	switch key {
	case l.byPlan:
		return full(n, l.plan)
	case l.byOut:
		return full(n+l.outside, l.known[key].limit)
	}
	return full(n, l.known[key].limit)
}

func (l *limitLife) state(keys []journal.LimitKey) string {
	var out []string
	for _, k := range keys {
		out = append(out, fmt.Sprintf("%s: %d hold it, known %+v, plan %+v, outside %d", k.Key, l.holding(k.Key), l.known[k.Key], l.plan, l.outside))
	}
	return strings.Join(out, "; ")
}

// compare holds what the store says of each key to the model.
func (l *limitLife) compare() {
	for _, k := range l.keys() {
		n, top, err := l.be.Holding(l.ctx, k)
		if want := l.using(k); err != nil || n != want {
			l.t.Errorf("Holding of %s says %d runs (%v), the model %d", k, n, err, want)
		}
		if want := l.known[k].limit; top != want { // the zero one when nobody gave any
			l.t.Errorf("Holding of %s says a maximum of %+v, the model %+v", k, top, want)
		}
		rows, n, err := l.be.Holders(l.ctx, k, 1000)
		if want := l.holding(k); err != nil || n != want || len(rows) != want {
			l.t.Errorf("Holders of %s says %d runs and lists %d (%v), the model %d", k, n, len(rows), err, want)
		}
	}
}

// finish opens every key and lets every run end. Then each key has room for a start again.
func (l *limitLife) finish() {
	l.note("finish")
	l.plan, l.outside = backend.MaxRuns(2), 0
	for _, k := range l.keys() {
		if l.known[k].from == fromHand {
			l.setLimit(k, backend.MaxRuns(1))
		}
	}
	l.advance(limitLease) // the workers that died are given up, and each wait is over
	for range 20 + 4*len(l.runs) {
		if l.quiet(); l.t.Failed() {
			return
		}
		r := l.some(inPass)
		if r == nil {
			break
		}
		l.end(r, journal.Settlement{Run: r.id, Status: journal.RunDone, Output: []byte(`1`), Codec: "json"})
	}
	for _, r := range l.runs {
		if !r.status.Stopped() {
			l.t.Errorf("run %s is %s at the end, with room in every key: %s", r.id, r.status, l.state(r.named))
		}
	}
	l.compare()
	for range 3 {
		l.start()
	}
}
