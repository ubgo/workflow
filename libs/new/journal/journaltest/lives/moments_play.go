package lives

import (
	"encoding/json"
	"errors"
	"slices"
	"strings"
	"time"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/journal"
	"github.com/ubgo/workflow/undo"
)

// at is called at each moment of a worker.
func (m *momentLife) at(p InsidePoint) {
	var acts []insideAct
	m.locked(func() {
		if m.isOver {
			return
		}
		m.times[p]++
		for _, a := range m.acts {
			if a.point == p && a.nth == m.times[p] {
				acts = append(acts, a)
			}
		}
	})
	if len(acts) == 2 && acts[0].what != acts[1].what && slices.ContainsFunc(acts, func(a insideAct) bool { return a.what == momentPrune }) &&
		slices.ContainsFunc(acts, func(a insideAct) bool { return a.what == momentStart }) {
		m.locked(func() { m.count[momentTogether]++ })
	}
	if panics, isLost := trips(p, acts); panics {
		m.locked(func() {
			m.moved = m.moved || isLost
			m.count[lifeTrips+", "+string(p)]++
		})
		defer panic(errTrips) // when the others have acted
	}
	done := make(chan struct{}, len(acts))
	for _, a := range acts { // two at one moment have no order
		go func() {
			m.act(a)
			done <- struct{}{}
		}()
	}
	for range acts {
		<-done
	}
}

func (m *momentLife) act(a insideAct) {
	if a.what == lifeTrips {
		return
	}
	var err error
	did := true
	switch a.what {
	case insideDeath:
		m.locked(func() { m.moved = true })
		m.host.Die()
	case lifeHang:
		m.locked(func() { m.moved = true })
		long := m.host.Hang()
		m.locked(func() { m.hangs = time.Now().Add(long) })
	case momentRelease:
		err = m.changeRelease(0)
	case momentPrune:
		err = m.host.Prune()
	case momentStart:
		did = m.start()
	case momentLetter:
		did = m.letter()
	case insideCancel:
		did = m.cancel()
	}
	m.locked(func() {
		m.say("%s (number %d): %s: %v, %v", a.point, a.nth, a.what, did, err)
		if err != nil {
			m.lie("an act fails", "%s: %v", a.what, err)
		}
		if did {
			m.count[a.what]++
			m.count["somebody acted "+string(a.point)]++
		}
	})
}

// changeRelease puts out the release, the next one for 0. After the new one alone the old one comes back.
func (m *momentLife) changeRelease(to int) error {
	m.starting.Lock()
	defer m.starting.Unlock()
	m.locked(func() {
		m.moved = len(m.released) > 0 // the first one takes over from nobody
		if m.release = to; to == 0 {
			if m.release = 1 + len(m.released)%3; m.hasBoth { // a round of each version may be left
				m.release = 2
			}
		}
		if m.released = append(m.released, m.release); len(m.released) > 1 && m.charging > 0 {
			m.count[momentMidCharge]++
		}
		to = m.release
		m.say("release %d comes", to)
	})
	return m.host.Release(m.definitions(to)...)
}

// last is the newest order.
func (m *momentLife) last() *momentRun {
	m.mu.Lock()
	defer m.mu.Unlock()
	if len(m.runs) == 0 {
		return nil
	}
	return m.runs[len(m.runs)-1]
}

func (m *momentLife) cancel() bool {
	o := m.last()
	err := m.st.Cancel(o.id)
	m.locked(func() {
		switch {
		case err == nil:
			o.isCancelled = true
		case !errors.Is(err, workflow.ErrRunEnded) && !errors.Is(err, journal.ErrNotFound):
			m.lie("an act fails", "a cancel: %v", err)
		}
	})
	return err == nil
}

// letter sends the newest order its next letter.
func (m *momentLife) letter() bool {
	o := m.last()
	m.starting.Lock() // so that letters come in the order of their numbers
	defer m.starting.Unlock()
	var n int
	m.locked(func() { m.nextID++; n = m.nextID })
	isLate := false
	if v, err := m.st.View(bg, o.id); err == nil {
		isLate = slices.ContainsFunc(v.Waits, func(w journal.Waiting) bool { return w.Until.Equal(time.Now()) })
	}
	err := m.host.Letter(o.id, momentLetters, n)
	m.locked(func() {
		switch {
		case err == nil:
			o.sent = append(o.sent, n)
			if m.say("letter %d goes to %s", n, o.id); isLate {
				m.count[momentLetterLate]++
			}
		case !errors.Is(err, workflow.ErrRunEnded) && !errors.Is(err, journal.ErrNotFound):
			m.lie("an act fails", "a letter: %v", err)
		}
	})
	return err == nil
}

// maxMomentRuns is how often the customer orders.
const maxMomentRuns = 4

// start orders under the key. While the key is taken there is no second order, and when it is free there is one.
func (m *momentLife) start() bool {
	m.starting.Lock()
	defer m.starting.Unlock()
	before := m.last()
	isFirst, hasEnded, isGone := before == nil, false, false
	if !isFirst {
		v, err := m.st.View(bg, before.id)
		isGone = errors.Is(err, journal.ErrNotFound)
		hasEnded = isGone || err == nil && v.Status.Ended()
	}
	if len(m.orders()) >= maxMomentRuns {
		return false
	}
	order := m.order(1)
	if !isFirst && m.byRef {
		order = workflow.Ref[MomentState, MomentState]("moment-order")
	}
	id, err := m.host.Start(order, m.keep)
	isFree := isFirst
	if !isFirst && !m.keep {
		v, verr := m.st.View(bg, before.id)
		isFree = errors.Is(verr, journal.ErrNotFound) || verr == nil && v.Status.Ended()
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	m.say("the customer orders: %s, %v", id, err)
	switch {
	case err == nil && m.runOf(id) != nil:
		m.lie("a new order has the id of an old one", "%s", id)
	case err == nil:
		if !isFree {
			m.lie("one key has two orders", "%s beside %s", id, before.id)
		}
		if m.runs = append(m.runs, &momentRun{id: id}); !isFirst {
			m.count[momentAgain]++
			if isGone {
				m.count[momentGone]++
			}
		}
	case !errors.Is(err, workflow.ErrExists) || errors.Is(err, workflow.ErrKeyConflict):
		m.lie("an order is refused, and nothing stands against it", "%v", err)
	case m.runOf(id) == nil:
		m.lie("a customer is told of an order that nobody made", "%s", id)
	case hasEnded && !m.keep:
		m.lie("an order is refused, and its key is free", "%s: %v", before.id, err)
	case isGone:
		m.count[momentKept]++
	}
	return true
}

// play has the customer order, and looks now and then until all orders are over.
func (m *momentLife) play() {
	if !m.start() {
		m.Fatal(m.log)
	}
	if err := m.changeRelease(1); err != nil {
		m.Fatal(err)
	}
	for _, d := range m.letters {
		m.beside.Add(1)
		go func() {
			defer m.beside.Done()
			timer := time.NewTimer(d)
			defer timer.Stop()
			select {
			case <-timer.C:
				m.letter()
			case <-m.over:
			}
		}()
	}
	for tick, quiet := 0, 0; quiet < 3; tick++ {
		<-time.After(5 * m.unit)
		isQuiet := true
		for _, o := range m.orders() {
			isQuiet = m.look(o) && isQuiet
		}
		isLie := false
		m.locked(func() {
			for _, n := range m.shipping {
				isQuiet = isQuiet && n == 0
			}
			if isQuiet = isQuiet && m.charging == 0 && time.Now().After(m.hangs); !isQuiet {
				quiet = 0
			}
			if isQuiet {
				quiet++
			}
			if tick > 200 {
				m.lie("an order comes to no end", "%d orders", len(m.runs))
			}
			isLie = m.fault != ""
		})
		if isLie {
			return
		}
		if quiet == 2 && m.later != "" {
			m.ordersAgain()
			m.later = ""
			quiet = 0
		}
		if tick == 20 { // from now on some worker has each version
			m.locked(func() { m.hasBoth = true })
			if err := m.changeRelease(2); err != nil {
				m.Fatal(err)
			}
		}
	}
	m.locked(func() { m.isOver = true })
	for _, o := range m.orders() {
		m.holdOrder(o)
	}
}

// stop ends what is still to come.
func (m *momentLife) stop() {
	m.locked(func() { m.isOver = true })
	close(m.over)
	m.beside.Wait()
}

func (m *momentLife) orders() []*momentRun {
	m.mu.Lock()
	defer m.mu.Unlock()
	return slices.Clone(m.runs)
}

// look sends an order the letters that it waits for, and repairs it when it failed on the depot. It reports
// whether the order and its children are over.
func (m *momentLife) look(o *momentRun) bool {
	v, err := m.st.View(bg, o.id)
	switch {
	case errors.Is(err, journal.ErrNotFound):
		return true
	case err != nil:
		m.Fatal(err)
	}
	switch v.Status {
	case journal.RunDone, journal.RunCancelled:
		return m.childrenStopped(v)
	case journal.RunFailed:
		if v.Err == nil || !strings.Contains(v.Err.Msg, errDepotClosed.Error()) {
			m.locked(func() { m.lie("an order ends on an error that nothing in it made", "%+v", v.Err) })
			return true
		}
		err := m.host.Repair(o.id, "ship#0")
		m.locked(func() {
			m.say("%s is repaired: %v", o.id, err)
			if err == nil {
				m.count[momentRepaired]++
			} else if !errors.Is(err, workflow.ErrRunEnded) && !(o.isCancelled && errors.Is(err, journal.ErrLeaseLost)) {
				m.lie("a failed order cannot be repaired", "%v", err)
			}
		})
	case journal.RunChanged:
		m.locked(func() { m.lie("an order is stopped as changed, and both releases fit it", "%+v", v.Err) })
	case journal.RunWaiting:
		if o == m.last() && slices.ContainsFunc(v.Waits, func(w journal.Waiting) bool { return strings.HasPrefix(w.Key, "rest#") }) {
			m.letter()
		}
	}
	return false
}

// childrenStopped reports whether the children of every round are over, those that a dead worker had too.
func (m *momentLife) childrenStopped(v journal.View) bool {
	all := slices.Clone(v.Children)
	for _, p := range v.Past {
		all = append(all, p.Children...)
	}
	for _, l := range all {
		kid, err := m.st.View(bg, l.Run)
		if err != nil && !errors.Is(err, journal.ErrNotFound) {
			m.Fatal(err)
		}
		if err == nil && !kid.Status.Stopped() {
			return false
		}
	}
	return true
}

// ordersAgain has the customer order just as the order before is deleted, or after it.
func (m *momentLife) ordersAgain() {
	prune := func() {
		if err := m.host.Prune(); err != nil {
			m.Error(err)
		}
	}
	if m.later == orderAfterPrune {
		prune()
		m.start()
		return
	}
	m.locked(func() { m.count[momentTogether]++ })
	done := make(chan struct{})
	go func() {
		defer close(done)
		prune()
	}()
	m.start()
	<-done
}

// holdOrder holds an order that is over to what was done.
func (m *momentLife) holdOrder(o *momentRun) {
	v, err := m.st.View(bg, o.id)
	if errors.Is(err, journal.ErrNotFound) {
		m.locked(func() { m.holdDeleted(o) })
		return
	}
	if err != nil {
		m.Fatal(err)
	}
	isSure := false
	if v.Status == journal.RunDone {
		var s MomentState
		if err := json.Unmarshal(v.Output, &s); err != nil {
			m.Fatal(err)
		}
		m.locked(func() {
			m.say("%s is done: %+v", o.id, s)
			m.holdDone(o, s)
			m.holdTimes(v)
			isSure = !slices.ContainsFunc(s.Rounds, func(r momentRound) bool { return r.Parcel == "" })
		})
	} else {
		m.locked(func() {
			isLate := v.Err != nil && strings.Contains(v.Err.Code, "timeout")
			if isLate && m.limit > 0 {
				m.count[momentLimit]++
			} else if !o.isCancelled {
				m.lie("an order is cancelled, and nobody asked for it", "%s: %+v", o.id, v.Err)
			}
		})
	}
	m.undoes(o, v.Status, isSure)
}

// holdDeleted holds one that was deleted: only one that is over is. m.mu is held.
func (m *momentLife) holdDeleted(o *momentRun) {
	if o.isCancelled || m.limit > 0 {
		return
	}
	for n := range m.plan {
		if len(m.of(m.charges, momentItem{o.id, n})) == 0 {
			m.lie("an order is deleted, and its work was not done", "no charge for round %d of %s", n, o.id)
		}
	}
}

func (m *momentLife) of(all map[string]*momentEffect, item momentItem) []string {
	var out []string
	for key, e := range all {
		if e.item == item {
			out = append(out, key)
		}
	}
	return out
}

// holdDone holds what an order heard to what the bank and the depot did. m.mu is held.
func (m *momentLife) holdDone(o *momentRun, s MomentState) {
	m.count[momentDone]++
	if len(s.Rounds) != len(m.plan) {
		m.lie("an order is done, and a round is missing", "%d of %d", len(s.Rounds), len(m.plan))
		return
	}
	for n, round := range s.Rounds {
		item := momentItem{o.id, n}
		c := m.charges[round.Receipt]
		switch {
		case c == nil || c.item != item:
			m.lie("an order has the receipt of another round", "%v: %+v", item, round)
		case round.Parcel == "" && len(c.backs) != 1:
			m.lie("the time of a child was over, and its charge was not given back", "%v: %v", item, c.backs)
		case round.Parcel != "" && len(c.backs) != 0:
			m.lie("a parcel was heard of, and its charge was given back", "%v: %v", item, c.backs)
		}
		if p := m.tolls[round.Toll]; m.plan[n].toll > 0 && (p == nil || p.item != item) {
			m.lie("an order has the toll of another round", "%v: %+v", item, round)
		}
		if round.Parcel != "" {
			if p := m.parcels[round.Parcel]; p == nil || p.item != item {
				m.lie("an order hears of the parcel of another round", "%v: %+v", item, round)
			}
		}
	}
	if len(s.Letters) < m.tail || len(s.Letters) > len(o.sent) || !slices.Equal(s.Letters, o.sent[:len(s.Letters)]) {
		m.lie("an order did not read its letters once each, in their order", "it read %v of %v", s.Letters, o.sent)
	}
	if len(s.News) > 0 && s.News[0] > 0 {
		m.count[momentNewRound]++
	}
	for i := 1; i < len(s.News); i++ {
		if s.News[i] != s.News[i-1]+1 {
			m.lie("an order goes back to the old release", "%v", s.News)
		}
	}
}

// holdTimes holds each call of a child to the time it had. m.mu is held.
func (m *momentLife) holdTimes(v journal.View) {
	calls := slices.Clone(v.Records)
	for _, p := range v.Past {
		calls = append(calls, p.Records...)
	}
	for _, r := range calls {
		var key string
		if r.ID != "ship" || r.Kind != journal.KindCall {
			continue
		}
		if !m.moved {
			m.count[momentTimed]++
		}
		isLate := r.Status == journal.StatusFailed && r.Err != nil && strings.Contains(r.Err.Code, "timeout")
		if r.Status == journal.StatusDone {
			if err := json.Unmarshal(r.Output, &key); err != nil {
				m.Error(err)
				return
			}
		} else if isLate {
			for k, p := range m.parcels {
				if m.isInput(r.Canon, p.item) {
					key = k
				}
			}
		}
		p := m.parcels[key]
		switch {
		case p == nil:
		case isLate && p.at.Before(r.WakeAt) && !m.moved && m.unit >= time.Second: // on a real clock its end takes time
			m.lie("a child that was done in time is not heard", "%v: done at %v, and its time was over at %v", p.item, p.at, r.WakeAt)
		case isLate:
			m.count[momentMissed]++
			// On a real clock a slow machine is late too, so only a life in a bubble is held to this.
			if plan := m.plan[p.item.Round]; !plan.detached && !plan.stubborn && !m.moved && m.unit >= time.Second && p.at.Sub(r.WakeAt) > momentTime*m.unit {
				m.lie("a child works on for long after its time was over", "%v: done at %v, and its time was over at %v", p.item, p.at, r.WakeAt)
			}
		case !p.at.Before(r.WakeAt):
			m.lie("a child that was done too late is heard", "%v: done at %v, and its time was over at %v", p.item, p.at, r.WakeAt)
		case r.WakeAt.Sub(p.at) <= m.unit:
			m.count[momentHeard]++
		}
	}
}

func (m *momentLife) isInput(b []byte, item momentItem) bool {
	var is momentItem
	return json.Unmarshal(b, &is) == nil && is == item
}

// undoes gives an order back. It is sure when the order heard of every parcel. When undo says that it did, nothing of the order stands.
func (m *momentLife) undoes(o *momentRun, status journal.RunStatus, isSure bool) {
	bank, _ := undo.Undoable(momentBank{m})
	depot, _ := undo.Undoable(momentDepot{m})
	toll, _ := undo.Undoable(momentToll{m})
	_, err := undo.Run(bg, m.st, o.id, []undo.Action{bank, depot, toll})
	m.mu.Lock()
	defer m.mu.Unlock()
	m.say("undo of %s, which is %s: %v", o.id, status, err)
	switch {
	case errors.Is(err, undo.ErrNotCovered):
		if status == journal.RunDone {
			isPruned := strings.Contains(err.Error(), "was pruned") // an older round of it
			if isPruned {
				m.count[momentPruned]++
			}
			if m.count[momentRefused]++; isSure && !isPruned {
				m.lie("undo asks a person, and nothing is in doubt", "%v", err)
			}
		}
		return
	case err != nil:
		m.lie("undo fails on an order that is over", "%v", err)
		return
	}
	for what, all := range map[string]map[string]*momentEffect{aCharge: m.charges, aParcel: m.parcels, aToll: m.tolls} {
		for key, e := range all {
			if e.item.Order == o.id && len(e.backs) != 1 {
				m.lie("undo says that all is back, and "+what+" stands", "%v: %s", e.item, key)
			}
		}
	}
	if status == journal.RunDone {
		m.count[momentUndone]++
	}
}
