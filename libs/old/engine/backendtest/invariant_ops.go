package backendtest

import (
	"context"
	"errors"
	"fmt"
	"strconv"
	"time"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/engine/backend"
)

// chaos runs random operations for d and returns how many runs it started.
func (iw *invWorld) chaos(ctx context.Context, d time.Duration) int {
	end := time.Now().Add(d)
	n := 0
	swept := make(chan struct{})
	sctx, stop := context.WithCancel(ctx)
	go func() {
		defer close(swept)
		for iw.be.looks(sctx, invLookEvery) {
			iw.sweep(sctx)
		}
	}()
	defer func() { stop(); <-swept }()
	for time.Now().Before(end) {
		iw.mu.Lock()
		op := iw.rnd.Intn(100)
		iw.mu.Unlock()
		switch {
		case op < 48:
			if iw.liveCount() < invMaxLive {
				iw.start(ctx, n)
				n++
			}
		case op < 54:
			iw.cancelOne(ctx)
		case op < 70:
			iw.signalOne(ctx)
		case op < 79:
			iw.changeLimit(ctx)
		case op < 81:
			iw.stopWorker(ctx)
		case op < 87:
			iw.resetOne(ctx)
		case op < 91:
			iw.resumeSome(ctx)
		case op < 95:
			iw.pauseOne(ctx)
		default:
			iw.signalOne(ctx)
		}
		if op%4 == 0 {
			iw.unpause(ctx) // a pause lasts a few operations
		}
		// The pace of the operations: they come at random times of the passes.
		iw.be.events(ctx, 1+op%4)
	}
	return n
}

// start starts run n with a random key, sometimes under an author's key
// that an earlier run may still hold.
func (iw *invWorld) start(ctx context.Context, n int) {
	iw.mu.Lock()
	in := invIn{N: n, Key: invKeys[iw.rnd.Intn(len(invKeys))], Wait: iw.rnd.Intn(3) == 0, Child: iw.rnd.Intn(3) == 0, Fail: iw.rnd.Intn(10) == 0}
	if iw.rnd.Intn(4) == 0 {
		in.Spawn, in.Leave = 1+iw.rnd.Intn(4), iw.rnd.Intn(2) == 0
	}
	if iw.rnd.Intn(5) == 0 {
		in.Next = invKeys[iw.rnd.Intn(len(invKeys))]
	}
	var opts []workflow.StartOption
	if iw.rnd.Intn(5) == 0 {
		opts = append(opts, workflow.Key("s"+strconv.Itoa(iw.rnd.Intn(10))))
	}
	iw.live[in.Key][n] = time.Now()
	iw.keysOf[n] = []string{in.Key}
	iw.mu.Unlock()
	h, err := iw.flow.Start(ctx, iw.engs[0], in, opts...)
	iw.mu.Lock()
	defer iw.mu.Unlock()
	if err != nil {
		delete(iw.live[in.Key], n)
		if !errors.Is(err, workflow.ErrExists) && ctx.Err() == nil {
			iw.errs = append(iw.errs, fmt.Sprintf("start %d: %v", n, err))
		}
		return
	}
	iw.ids[n], iw.started[n] = h.Ref().ID, h.Ref().ID
	if in.Wait {
		iw.waits[h.Ref().ID] = true
	}
}

// inCall is, half the time, a run inside a call of a limit key: a cancel
// then lands while the run holds its slot, which it must keep until it
// settles.
func (iw *invWorld) inCall() (workflow.RunID, bool) {
	iw.mu.Lock()
	defer iw.mu.Unlock()
	if iw.rnd.Intn(2) == 0 {
		return "", false
	}
	for _, k := range invKeys {
		for run := range iw.running[k] {
			return run, true
		}
	}
	return "", false
}

// pick is a random started run, or false.
func (iw *invWorld) pick() (workflow.RunID, bool) {
	iw.mu.Lock()
	defer iw.mu.Unlock()
	if len(iw.ids) == 0 {
		return "", false
	}
	n := iw.rnd.Intn(len(iw.ids))
	for _, id := range iw.ids {
		if n == 0 {
			return id, true
		}
		n--
	}
	return "", false
}

func (iw *invWorld) cancelOne(ctx context.Context) {
	id, ok := iw.inCall()
	if !ok {
		id, ok = iw.pick()
	}
	if ok {
		err := iw.engs[1].Cancel(ctx, workflow.RunRef{ID: id})
		iw.count("cancelled", err)
		if err != nil && !errors.Is(err, workflow.ErrRunEnded) && ctx.Err() == nil {
			iw.failf("cancel %s: %v", id, err)
		}
	}
}

func (iw *invWorld) signalOne(ctx context.Context) {
	if id, ok := iw.pick(); ok {
		err := workflow.Send(ctx, iw.engs[2], workflow.RunRef{ID: id}, iw.sig, 1)
		iw.count("signalled", err)
		if err != nil && !errors.Is(err, workflow.ErrRunEnded) && ctx.Err() == nil {
			iw.failf("signal %s: %v", id, err)
		}
	}
}

// changeLimit sets a random key's cap. The history records the higher of
// the old and the new cap before the write and the new one after it, so a
// lowered cap counts only from when it is in force.
func (iw *invWorld) changeLimit(ctx context.Context) {
	iw.mu.Lock()
	key := invKeys[iw.rnd.Intn(len(invKeys))]
	l := backend.NoLimit
	if c := iw.rnd.Intn(10); c < 9 {
		l = backend.MaxRuns(c % 4)
	}
	old := iw.caps[key][len(iw.caps[key])-1].l
	iw.caps[key] = append(iw.caps[key], invCap{at: time.Now(), l: higher(old, l)})
	iw.mu.Unlock()
	err := iw.engs[0].SetLimit(ctx, key, l)
	iw.count("limit changed", err)
	iw.mu.Lock()
	iw.caps[key] = append(iw.caps[key], invCap{at: time.Now(), l: l})
	iw.mu.Unlock()
	if err != nil && ctx.Err() == nil {
		iw.failf("set limit %s: %v", key, err)
	}
}

func higher(a, b backend.Limit) backend.Limit {
	an, ac := a.N()
	bn, bc := b.N()
	if !ac || !bc {
		return backend.NoLimit
	}
	return backend.MaxRuns(max(an, bn))
}
