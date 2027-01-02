package backendtest

import (
	"context"
	"fmt"
	"slices"
	"strconv"
	"sync"
	"time"

	"github.com/ubgo/workflow"
	"github.com/ubgo/workflow/journal"
)

// call is a Run function that counts itself running under its run's limit
// key while it runs, and now and then stalls past the lease it began under: it stops
// counting when the fenced pass's ctx ends, as the call's work would stop,
// but returns late anyway, as a call that ignores its ctx does.
func (iw *invWorld) call(wctx workflow.Ctx, key string, n int) func(context.Context) (string, error) {
	run := workflow.Info(wctx).Ref.ID
	if key == "" {
		iw.mu.Lock()
		if !slices.Contains(iw.children, run) {
			iw.children = append(iw.children, run)
		}
		iw.mu.Unlock()
	}
	return func(ctx context.Context) (string, error) {
		iw.mu.Lock()
		stall := iw.rnd.Intn(50) == 0
		lasts := iw.rnd.Intn(4) // events
		iw.mu.Unlock()
		if key != "" {
			iw.enter(ctx, key, run, n)
		}
		// The call leaves when its body returns, before the engine sees
		// the result, or when its ctx ends, whichever comes first.
		var once sync.Once
		leave := func() {
			if key != "" {
				once.Do(func() { iw.leave(key, run) })
			}
		}
		left := make(chan struct{})
		go func() {
			select {
			case <-ctx.Done():
				leave()
			case <-left:
			}
		}()
		if stall {
			iw.mu.Lock()
			iw.stalls++
			iw.did["stalled"]++
			iw.mu.Unlock()
			if !iw.be.outlast(iw.round, ctx, run) {
				iw.failf("a stalled call of run %s saw neither its lease renewed nor the run go on without it", run)
			}
		} else {
			iw.be.events(iw.round, lasts)
		}
		leave()
		close(left)
		invSeq.Lock()
		invSeq.n++
		out := strconv.Itoa(invSeq.n)
		invSeq.Unlock()
		return out + ";", nil
	}
}

// enter counts a run inside a call of key and checks the cap.
func (iw *invWorld) enter(ctx context.Context, key string, run workflow.RunID, in int) {
	iw.mu.Lock()
	defer iw.mu.Unlock()
	iw.entered[in] = true
	iw.running[key][run]++
	iw.callCtx[run] = ctx
	if iw.running[key][run] > 1 {
		iw.errs = append(iw.errs, fmt.Sprintf("run %s runs two calls of key %s at once", run, key))
	}
	n := iw.inside(key)
	iw.peak = max(iw.peak, n)
	if bound, capped := iw.bound(key); capped && n > bound {
		iw.errs = append(iw.errs, fmt.Sprintf("key %s: %d runs inside a call, the highest cap since its oldest live run is %d", key, n, bound))
	}
}

func (iw *invWorld) leave(key string, run workflow.RunID) {
	iw.mu.Lock()
	defer iw.mu.Unlock()
	if iw.running[key][run]--; iw.running[key][run] <= 0 {
		delete(iw.running[key], run)
		delete(iw.callCtx, run)
	}
}

// inside counts the runs inside a call of key whose call ctx is still live.
// A call whose ctx has ended (a cancel, a fence, a drain) is asked to stop,
// and the bound holds only for calls that honour their ctx, so it is left
// out; reading ctx.Err here, rather than waiting for the leave the ctx
// starts, keeps goroutine timing out of the count. Under mu.
func (iw *invWorld) inside(key string) int {
	n := 0
	for run := range iw.running[key] {
		if c := iw.callCtx[run]; c == nil || c.Err() == nil {
			n++
		}
	}
	return n
}

// bound is the highest cap of key in force since the oldest live run of the
// key that has entered a call was started. It holds: the holders of a key
// are at most the cap in force at the latest admission among them, which
// came after that run's admission, and so after its start. A run that has
// not entered a call yet is left out of the window, since a run blocked for
// long would make it loose. Under mu.
func (iw *invWorld) bound(key string) (int, bool) {
	from := time.Now()
	for n, at := range iw.live[key] {
		if iw.entered[n] && at.Before(from) {
			from = at
		}
	}
	hi, i := 0, 0
	caps := iw.caps[key]
	for i+1 < len(caps) && !caps[i+1].at.After(from) {
		i++
	}
	for ; i < len(caps); i++ {
		n, capped := caps[i].l.N()
		if !capped {
			return 0, false
		}
		hi = max(hi, n)
	}
	return hi, true
}

// observe checks every saved record and every run end the engines report.
func (iw *invWorld) observe(o journal.Observed) {
	iw.mu.Lock()
	defer iw.mu.Unlock()
	at := invAttempt{run: o.Run, instance: o.Instance, attempt: o.Attempt}
	if o.Record.Key != "" && o.Record.Status == journal.StatusDone && o.Record.Kind == journal.KindRun {
		if broken := iw.saved(at, o.Record.Key, string(o.Record.Output)); broken != "" {
			iw.errs = append(iw.errs, broken)
		}
	}
	if o.Status == journal.RunDone {
		if broken := iw.ended(at); broken != "" {
			iw.errs = append(iw.errs, broken)
		}
	}
}
